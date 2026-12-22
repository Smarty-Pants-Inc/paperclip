// test-budget:allow-standalone-db: the real retention scan visits every company and needs an isolated ledger and object store.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { beforeAll, afterAll, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  companies,
  createDb,
  executionWorkspaceSnapshots as snapshots,
  executionWorkspaces,
  heartbeatRuns,
  issues,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { loadConfig } from "../config.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import {
  REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS,
  remoteWorkspaceSnapshotRetentionService,
} from "./remote-workspace-snapshot-retention.js";
import {
  beginWorkspaceSnapshot,
  getWorkspaceSnapshot,
  loadWorkspaceSnapshotArchive,
  uploadWorkspaceSnapshot,
} from "./remote-workspace-snapshot-storage.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let root: string;
let storage: ReturnType<typeof createStorageService>;

beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("sole-save-retention-", { localOnly: true });
  db = createDb(postgres.connectionString);
  root = await mkdtemp(path.join(tmpdir(), "sole-save-retention-"));
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  storage = createStorageService(createLocalDiskStorageProvider(path.join(root, "objects")));
}, 120_000);

afterAll(async () => {
  vi.unstubAllEnvs();
  await postgres?.cleanup();
  if (root) await rm(root, { recursive: true, force: true });
});

async function company(prefix: string) {
  const id = randomUUID();
  await db.insert(companies).values({ id, name: `Retention ${prefix}`, issuePrefix: `R${id.slice(0, 6)}` });
  return id;
}

async function save(input: {
  companyId: string;
  workspaceId: string;
  generation: number;
  epoch: number;
  parentSnapshotId?: string | null;
  runId?: string | null;
  status: "uploaded" | "committed";
  deleteAfter?: Date | null;
  content?: Buffer;
}) {
  const operationId = randomUUID();
  const { id: snapshotId } = await beginWorkspaceSnapshot(db, {
    companyId: input.companyId,
    workspaceId: input.workspaceId,
    operationId,
    runId: input.runId ?? null,
    parentSnapshotId: input.parentSnapshotId ?? null,
    generation: input.generation,
    epoch: input.epoch,
  });
  const bytes = input.content ?? randomBytes(96);
  const archivePath = path.join(root, `archive-${snapshotId}`);
  await writeFile(archivePath, bytes);
  const manifestDigest = createHash("sha256").update(bytes).digest("hex");
  const { objectKey } = await uploadWorkspaceSnapshot({ db, storage, companyId: input.companyId, workspaceId: input.workspaceId,
    snapshotId, archivePath, manifestDigest });
  await db.update(snapshots).set({ status: input.status, deleteAfter: input.deleteAfter ?? null }).where(eq(snapshots.id, snapshotId));
  return { snapshotId, operationId, objectKey, bytes };
}

async function workspace(companyId: string, snapshotId: string, id = randomUUID(), name = "Shared workspace") {
  await db.insert(executionWorkspaces).values({
    id,
    companyId,
    mode: "shared_workspace",
    strategyType: "shared_workspace",
    name,
    metadata: { remoteWorkspace: { snapshotId, epoch: 2, dirty: false } },
  });
  return id;
}

async function archiveBytes(companyId: string, workspaceId: string, snapshotId: string) {
  const targetPath = path.join(root, `restored-${randomUUID()}`);
  const reference = await getWorkspaceSnapshot(db, { companyId, workspaceId, snapshotId });
  expect(reference).not.toBeNull();
  await loadWorkspaceSnapshotArchive({ storage, reference: reference!, targetPath });
  return readFile(targetPath);
}

function worker(now: () => Date) {
  return remoteWorkspaceSnapshotRetentionService(db, { storage, now, ...loadConfig(null).remoteWorkspaceSnapshotRetention });
}

it("keeps the only committed save of a deleted workspace readable past the grace", async () => {
  const companyId = await company("deleted");
  const workspaceId = randomUUID();
  const saved = await save({ companyId, workspaceId, generation: 1, epoch: 1, status: "committed" });
  await workspace(companyId, saved.snapshotId, workspaceId, "Deleted workspace");
  await db.delete(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));

  const start = new Date("2031-01-01T00:00:00.000Z");
  let now = start;
  const retention = worker(() => now);
  await retention.tick();
  now = new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS + 60_000);
  await retention.tick();

  const [row] = await db.select().from(snapshots).where(eq(snapshots.id, saved.snapshotId));
  expect(row).toMatchObject({ status: "committed", deleteAfter: null });
  expect((await storage.headObject(companyId, saved.objectKey)).exists).toBe(true);
  expect(await archiveBytes(companyId, workspaceId, saved.snapshotId)).toEqual(saved.bytes);
}, 60_000);

it("keeps the newest committed save of a re-pointed workspace's old line", async () => {
  const companyId = await company("repointed");
  const oldWorkspaceId = randomUUID();
  const replacementWorkspaceId = randomUUID();
  const older = await save({ companyId, workspaceId: oldWorkspaceId, generation: 1, epoch: 1, status: "committed" });
  const oldLineNewest = await save({ companyId, workspaceId: oldWorkspaceId, generation: 2, epoch: 2,
    parentSnapshotId: older.snapshotId, status: "committed" });
  const replacement = await save({ companyId, workspaceId: replacementWorkspaceId, generation: 1, epoch: 1,
    status: "committed" });
  await workspace(companyId, replacement.snapshotId, oldWorkspaceId, "Re-pointed workspace");
  await workspace(companyId, replacement.snapshotId, replacementWorkspaceId, "Replacement workspace");

  const start = new Date("2031-01-02T00:00:00.000Z");
  let now = start;
  const retention = worker(() => now);
  await retention.tick();
  now = new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS + 60_000);
  await retention.tick();

  const [olderRow] = await db.select().from(snapshots).where(eq(snapshots.id, older.snapshotId));
  expect(olderRow?.status).toBe("deleted");
  const [newestRow] = await db.select().from(snapshots).where(eq(snapshots.id, oldLineNewest.snapshotId));
  expect(newestRow).toMatchObject({ status: "committed", deleteAfter: null });
  expect((await storage.headObject(companyId, oldLineNewest.objectKey)).exists).toBe(true);
  expect(await archiveBytes(companyId, oldWorkspaceId, oldLineNewest.snapshotId)).toEqual(oldLineNewest.bytes);
  const [replacementRow] = await db.select().from(snapshots).where(eq(snapshots.id, replacement.snapshotId));
  expect(replacementRow).toMatchObject({ status: "committed", deleteAfter: null });
}, 60_000);

it("still schedules and deletes an older committed save when a verified newer same-lineage save exists", async () => {
  const companyId = await company("older");
  const workspaceId = randomUUID();
  const older = await save({ companyId, workspaceId, generation: 1, epoch: 1, status: "committed" });
  const newer = await save({ companyId, workspaceId, generation: 2, epoch: 2, parentSnapshotId: older.snapshotId,
    status: "committed" });
  await workspace(companyId, newer.snapshotId, workspaceId, "Replaced workspace");
  await db.delete(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));

  const start = new Date("2031-01-03T00:00:00.000Z");
  let now = start;
  const retention = worker(() => now);
  await retention.tick();
  const [scheduledOlder] = await db.select().from(snapshots).where(eq(snapshots.id, older.snapshotId));
  expect(scheduledOlder).toMatchObject({ status: "superseded", deleteAfter: new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS) });
  const [keptNewer] = await db.select().from(snapshots).where(eq(snapshots.id, newer.snapshotId));
  expect(keptNewer).toMatchObject({ status: "committed", deleteAfter: null });

  now = new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS + 60_000);
  await retention.tick();
  const [deletedOlder] = await db.select().from(snapshots).where(eq(snapshots.id, older.snapshotId));
  expect(deletedOlder?.status).toBe("deleted");
  expect((await storage.headObject(companyId, older.objectKey)).exists).toBe(false);
  const [stillKeptNewer] = await db.select().from(snapshots).where(eq(snapshots.id, newer.snapshotId));
  expect(stillKeptNewer).toMatchObject({ status: "committed", deleteAfter: null });
  expect((await storage.headObject(companyId, newer.objectKey)).exists).toBe(true);
  expect(await archiveBytes(companyId, workspaceId, newer.snapshotId)).toEqual(newer.bytes);
}, 60_000);

it("keeps a terminal writer's save in a shared workspace while a Retry receipt can still recover it", async () => {
  const companyId = await company("recovery");
  const writerA = randomUUID();
  const writerB = randomUUID();
  await db.insert(agents).values([
    { id: writerA, companyId, name: "Writer A", adapterType: "paperclip_runner" },
    { id: writerB, companyId, name: "Writer B", adapterType: "paperclip_runner" },
  ]);
  const issueA = randomUUID();
  const issueB = randomUUID();
  await db.insert(issues).values([
    { id: issueA, companyId, title: "Writer A task", status: "in_progress", assigneeAgentId: writerA },
    { id: issueB, companyId, title: "Writer B task", status: "done", assigneeAgentId: writerB },
  ]);
  const workspaceId = randomUUID();
  const runA = randomUUID();
  const runB = randomUUID();
  const started = new Date("2031-01-04T00:00:00.000Z");
  const saveA = await save({ companyId, workspaceId, generation: 1, epoch: 1, runId: runA, status: "committed" });
  const saveB = await save({ companyId, workspaceId, generation: 2, epoch: 2, runId: runB,
    parentSnapshotId: saveA.snapshotId, status: "committed" });
  await workspace(companyId, saveB.snapshotId, workspaceId, "Shared writer workspace");

  await db.insert(heartbeatRuns).values([
    {
      id: runA,
      companyId,
      agentId: writerA,
      scopeKind: "issue",
      issueId: issueA,
      nativeIssueId: issueA,
      runtimeMode: "native",
      status: "failed",
      createdAt: new Date(started.getTime() - 120_000),
      finishedAt: new Date(started.getTime() - 60_000),
      runnerProfileJson: {
        remoteWorkspace: {
          schema: "paperclip.remote-workspace-run.v1",
          workspaceId,
          leaseId: randomUUID(),
          providerLeaseId: "fixture-lease-a",
          remoteCwd: "/tmp/fixture-a",
          epoch: 1,
          state: "saved",
          snapshotId: saveA.snapshotId,
        },
      },
      resultJson: {},
    },
    {
      id: runB,
      companyId,
      agentId: writerB,
      scopeKind: "issue",
      issueId: issueB,
      nativeIssueId: issueB,
      runtimeMode: "native",
      status: "succeeded",
      createdAt: new Date(started.getTime() - 30_000),
      finishedAt: new Date(started.getTime() - 10_000),
      runnerProfileJson: {
        remoteWorkspace: {
          schema: "paperclip.remote-workspace-run.v1",
          workspaceId,
          leaseId: randomUUID(),
          providerLeaseId: "fixture-lease-b",
          remoteCwd: "/tmp/fixture-b",
          epoch: 2,
          state: "saved",
          snapshotId: saveB.snapshotId,
        },
      },
      resultJson: {},
    },
  ]);
  const retryReceipt = randomUUID();
  await db.insert(agentWakeupRequests).values({
    id: retryReceipt,
    companyId,
    agentId: writerA,
    source: "fixture",
    reason: "task_retry",
    status: "deferred_issue_execution",
    idempotencyKey: `task-retry:${randomUUID()}`,
    payload: {
      issueId: issueA,
      taskRetry: {
        schema: "paperclip.task-retry.v1",
        generationId: randomUUID(),
        sourceRunId: runA,
        actorId: "fixture-user",
        actorSource: "session",
        strategy: "evaluate",
      },
    },
  });
  // The other writer publishes B; A is superseded and its deadline is already past.
  await db.update(snapshots).set({
    status: "superseded",
    deleteAfter: new Date(started.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS),
  }).where(eq(snapshots.id, saveA.snapshotId));

  let now = new Date(started.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS + 60_000);
  const retention = worker(() => now);
  await retention.tick();

  const [keptA] = await db.select().from(snapshots).where(eq(snapshots.id, saveA.snapshotId));
  expect(keptA).toMatchObject({
    status: "superseded",
    deleteAfter: null,
    metadata: { retentionPin: { kind: "run", runId: runA } },
  });
  expect((await storage.headObject(companyId, saveA.objectKey)).exists).toBe(true);
  expect(await archiveBytes(companyId, workspaceId, saveA.snapshotId)).toEqual(saveA.bytes);
  const [keptB] = await db.select().from(snapshots).where(eq(snapshots.id, saveB.snapshotId));
  expect(keptB).toMatchObject({ status: "committed", deleteAfter: null });
  expect((await storage.headObject(companyId, saveB.objectKey)).exists).toBe(true);

  // Retiring the Retry receipt and closing the task releases the pin, and the retained deadline then applies.
  await db.update(agentWakeupRequests).set({ status: "skipped", error: "task_retry_superseded", finishedAt: now })
    .where(eq(agentWakeupRequests.id, retryReceipt));
  await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueA));
  await retention.tick();
  const [releasedA] = await db.select().from(snapshots).where(eq(snapshots.id, saveA.snapshotId));
  expect(releasedA?.status).toBe("deleted");
  expect((await storage.headObject(companyId, saveA.objectKey)).exists).toBe(false);
}, 60_000);
