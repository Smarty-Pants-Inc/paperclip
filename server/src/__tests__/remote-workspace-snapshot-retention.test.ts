import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  companies,
  createDb,
  executionWorkspaces,
  executionWorkspaceSnapshots,
  workspaceOperations,
  type Db,
} from "@paperclipai/db";
import {
  REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS,
  remoteWorkspaceSnapshotRetentionService,
} from "../services/remote-workspace-snapshot-retention.js";
import type { StorageService } from "../storage/types.js";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
  type EmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

function createMemoryStorage() {
  const objects = new Set<string>();
  const deletedKeys: string[] = [];
  const storage = {
    deleteObject: async (_companyId: string, objectKey: string) => {
      objects.delete(objectKey);
      deletedKeys.push(objectKey);
    },
    headObject: async (_companyId: string, objectKey: string) => ({
      exists: objects.has(objectKey),
    }),
  } as unknown as StorageService;
  return { storage, objects, deletedKeys };
}

describeEmbeddedPostgres("remoteWorkspaceSnapshotRetentionService", () => {
  let embeddedDb: EmbeddedPostgresTestDatabase;
  let db: Db;
  let companyId: string;

  beforeAll(async () => {
    embeddedDb = await startEmbeddedPostgresTestDatabase("paperclip-snapshot-retention-");
    db = createDb(embeddedDb.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await embeddedDb.cleanup();
  });

  beforeEach(async () => {
    await db.execute(sql`truncate table execution_workspace_snapshots, workspace_operations, execution_workspaces, companies cascade`);
    companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Retention Co",
      issuePrefix: `R${companyId.slice(0, 4).toUpperCase()}`,
    });
  });

  async function seedWorkspace(snapshotId: string | null) {
    const workspaceId = randomUUID();
    await db.insert(executionWorkspaces).values({
      id: workspaceId,
      companyId,
      mode: "isolated_workspace",
      strategyType: "git_worktree",
      name: `ws-${workspaceId.slice(0, 8)}`,
      status: "active",
      metadata: snapshotId ? { remoteWorkspace: { snapshotId, epoch: 1, dirty: false } } : {},
    });
    return workspaceId;
  }

  it("selects due, stale-deadline, orphaned, and unpinned snapshots while skipping deleted, future-grace, healthy-committed, and pinned rows", async () => {
    const now = new Date("2026-12-14T15:00:00.000Z");
    const { storage, objects, deletedKeys } = createMemoryStorage();

    const healthyCommittedId = randomUUID();
    const healthyWs = await seedWorkspace(healthyCommittedId);
    const staleCommittedId = randomUUID();
    const staleWs = await seedWorkspace(staleCommittedId);
    const orphanedCommittedId = randomUUID();
    const keptOrphanedCommittedId = randomUUID();
    const orphanedWs = await seedWorkspace(randomUUID());

    const dueSupersededId = randomUUID();
    const duePendingId = randomUUID();
    const dueUploadedId = randomUUID();
    const dueDeleteRequestedId = randomUUID();
    const futureSupersededId = randomUUID();
    const deletedSnapshotId = randomUUID();
    const pinnedSupersededId = randomUUID();
    const unpinnedSupersededId = randomUUID();

    const dueKey = `${companyId}/workspace-snapshots/${healthyWs}/${dueSupersededId}/archive.tar`;
    objects.add(dueKey);

    const pinOpId = randomUUID();
    await db.insert(workspaceOperations).values({
      id: pinOpId,
      companyId,
      executionWorkspaceId: healthyWs,
      phase: "remote_workspace_migration",
      status: "failed",
      metadata: { lastFailure: { message: "pinned" } },
    });

    await db.insert(executionWorkspaceSnapshots).values([
      {
        id: healthyCommittedId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: randomUUID(),
        generation: 1,
        epoch: 1,
        status: "committed",
        deleteAfter: null,
      },
      {
        id: staleCommittedId,
        companyId,
        executionWorkspaceId: staleWs,
        sourceOperationId: randomUUID(),
        generation: 1,
        epoch: 1,
        status: "committed",
        deleteAfter: new Date(now.getTime() + 86_400_000),
      },
      {
        id: orphanedCommittedId,
        companyId,
        executionWorkspaceId: orphanedWs,
        sourceOperationId: randomUUID(),
        generation: 1,
        epoch: 1,
        status: "committed",
        deleteAfter: null,
      },
      {
        id: keptOrphanedCommittedId,
        companyId,
        executionWorkspaceId: orphanedWs,
        sourceOperationId: randomUUID(),
        generation: 2,
        epoch: 1,
        status: "committed",
        deleteAfter: null,
      },
      {
        id: dueSupersededId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: randomUUID(),
        generation: 2,
        epoch: 1,
        status: "superseded",
        objectKey: dueKey,
        deleteAfter: new Date(now.getTime() - 1_000),
      },
      {
        id: duePendingId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: randomUUID(),
        generation: 3,
        epoch: 1,
        status: "pending",
        deleteAfter: new Date(now.getTime() - 1_000),
      },
      {
        id: dueUploadedId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: randomUUID(),
        generation: 4,
        epoch: 1,
        status: "uploaded",
        deleteAfter: new Date(now.getTime() - 1_000),
      },
      {
        id: dueDeleteRequestedId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: randomUUID(),
        generation: 5,
        epoch: 1,
        status: "delete_requested",
        deleteAfter: new Date(now.getTime() - 1_000),
      },
      {
        id: futureSupersededId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: randomUUID(),
        generation: 6,
        epoch: 1,
        status: "superseded",
        deleteAfter: new Date(now.getTime() + 2 * 86_400_000),
      },
      {
        id: deletedSnapshotId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: randomUUID(),
        generation: 7,
        epoch: 1,
        status: "deleted",
        deleteAfter: new Date(now.getTime() - 10_000),
      },
      {
        id: pinnedSupersededId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: pinOpId,
        generation: 8,
        epoch: 1,
        status: "superseded",
        deleteAfter: null,
        metadata: { retentionPin: { kind: "operation", operationId: pinOpId } },
      },
      {
        id: unpinnedSupersededId,
        companyId,
        executionWorkspaceId: healthyWs,
        sourceOperationId: randomUUID(),
        generation: 9,
        epoch: 1,
        status: "superseded",
        deleteAfter: null,
      },
    ]);

    const service = remoteWorkspaceSnapshotRetentionService(db, { storage, now: () => now, batchSize: 3 });

    const totals = { checked: 0, pinned: 0, scheduled: 0, deleted: 0, failed: 0 };
    let ticks = 0;
    while (ticks < 10) {
      ticks++;
      const res = await service.tick();
      totals.checked += res.checked;
      totals.pinned += res.pinned;
      totals.scheduled += res.scheduled;
      totals.deleted += res.deleted;
      totals.failed += res.failed;
      if (!res.truncated) break;
    }

    expect(ticks).toBe(3);
    expect(totals).toEqual({ checked: 7, pinned: 1, scheduled: 2, deleted: 4, failed: 0 });
    expect(deletedKeys).toEqual([dueKey]);

    const [staleRow] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, staleCommittedId));
    expect(staleRow?.status).toBe("committed");
    expect(staleRow?.deleteAfter).toBeNull();
    expect(staleRow?.metadata).toMatchObject({ retentionPin: { kind: "workspace" } });

    const [orphanedRow] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, orphanedCommittedId));
    expect(orphanedRow?.status).toBe("superseded");
    expect(orphanedRow?.deleteAfter?.getTime()).toBe(now.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS);

    const [keptOrphanedRow] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, keptOrphanedCommittedId));
    expect(keptOrphanedRow?.status).toBe("committed");
    expect(keptOrphanedRow?.deleteAfter).toBeNull();

    const [unpinnedRow] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, unpinnedSupersededId));
    expect(unpinnedRow?.status).toBe("superseded");
    expect(unpinnedRow?.deleteAfter?.getTime()).toBe(now.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS);

    const [pinnedRow] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, pinnedSupersededId));
    expect(pinnedRow?.status).toBe("superseded");
    expect(pinnedRow?.deleteAfter).toBeNull();

    const [futureRow] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, futureSupersededId));
    expect(futureRow?.status).toBe("superseded");

    const nextDeadline = await service.nextDeadlineAt();
    expect(nextDeadline).toBe(now.getTime() + 2 * 86_400_000);

    await db.update(workspaceOperations).set({
      metadata: { lastFailure: { message: "pinned" }, retiredSave: { at: now.toISOString() } },
    }).where(eq(workspaceOperations.id, pinOpId));

    const releasedTick = await service.tick();
    expect(releasedTick).toEqual({ checked: 1, pinned: 0, scheduled: 1, deleted: 0, failed: 0, truncated: false });
  });

  it("keeps a deleted workspace's newest committed generation after the grace and removes only older committed generations", async () => {
    const start = new Date("2026-12-14T15:00:00.000Z");
    const { storage, objects, deletedKeys } = createMemoryStorage();
    const workspaceId = randomUUID();
    const newestId = randomUUID();
    const older = [
      { id: randomUUID(), generation: 1 },
      { id: randomUUID(), generation: 2 },
    ];
    await db.insert(executionWorkspaces).values({
      id: workspaceId,
      companyId,
      mode: "isolated_workspace",
      strategyType: "git_worktree",
      name: "deleted-workspace",
      status: "archived",
      metadata: { remoteWorkspace: { snapshotId: newestId, epoch: 1, dirty: false } },
    });
    const committedRows: Array<typeof executionWorkspaceSnapshots.$inferInsert> = [
      ...older.map(row => ({
        id: row.id,
        companyId,
        executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(),
        generation: row.generation,
        epoch: 1,
        status: "committed" as const,
        deleteAfter: null,
        objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${row.id}/archive.tar`,
      })),
      {
        id: newestId,
        companyId,
        executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(),
        generation: 3,
        epoch: 1,
        status: "committed" as const,
        deleteAfter: null,
        objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${newestId}/archive.tar`,
      },
    ];
    for (const row of committedRows) objects.add(row.objectKey!);
    await db.insert(executionWorkspaceSnapshots).values(committedRows);
    await db.delete(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));

    let now = start;
    const service = remoteWorkspaceSnapshotRetentionService(db, { storage, now: () => now });
    expect(await service.tick()).toEqual({ checked: 2, pinned: 0, scheduled: 2, deleted: 0, failed: 0, truncated: false });
    const afterSchedule = new Map((await db.select().from(executionWorkspaceSnapshots)).map(row => [row.id, row]));
    expect(afterSchedule.get(newestId)).toMatchObject({ status: "committed", deleteAfter: null });
    for (const row of older) {
      expect(afterSchedule.get(row.id)).toMatchObject({
        status: "superseded",
        deleteAfter: new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS),
      });
    }

    now = new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS + 1_000);
    expect(await service.tick()).toEqual({ checked: 2, pinned: 0, scheduled: 0, deleted: 2, failed: 0, truncated: false });
    const afterCleanup = new Map((await db.select().from(executionWorkspaceSnapshots)).map(row => [row.id, row]));
    expect(afterCleanup.get(newestId)).toMatchObject({ status: "committed", deleteAfter: null });
    for (const row of older) expect(afterCleanup.get(row.id)).toMatchObject({ status: "deleted", deleteAfter: null });
    const olderKeys = committedRows.filter(row => older.some(item => item.id === row.id)).map(row => row.objectKey!);
    expect(deletedKeys.sort()).toEqual(olderKeys.sort());
    expect(objects.has(committedRows.find(row => row.id === newestId)!.objectKey!)).toBe(true);
  });

  it("keeps the newest committed generation of a re-pointed workspace's old line", async () => {
    const start = new Date("2026-12-14T15:00:00.000Z");
    const { storage, deletedKeys } = createMemoryStorage();
    const workspaceId = randomUUID();
    const replacementWorkspaceId = randomUUID();
    const replacementSnapshotId = randomUUID();
    const oldLine = [
      { id: randomUUID(), generation: 1 },
      { id: randomUUID(), generation: 2 },
      { id: randomUUID(), generation: 3 },
    ];
    const originalNewestId = oldLine[2]!.id;
    await db.insert(executionWorkspaces).values([
      {
        id: workspaceId,
        companyId,
        mode: "isolated_workspace",
        strategyType: "git_worktree",
        name: "old-workspace",
        status: "active",
        metadata: { remoteWorkspace: { snapshotId: originalNewestId, epoch: 1, dirty: false } },
      },
      {
        id: replacementWorkspaceId,
        companyId,
        mode: "isolated_workspace",
        strategyType: "git_worktree",
        name: "replacement-workspace",
        status: "active",
        metadata: { remoteWorkspace: { snapshotId: replacementSnapshotId, epoch: 1, dirty: false } },
      },
    ]);
    const snapshots: Array<typeof executionWorkspaceSnapshots.$inferInsert> = [
      ...oldLine.map(row => ({
        id: row.id,
        companyId,
        executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(),
        generation: row.generation,
        epoch: 1,
        status: "committed" as const,
        deleteAfter: null,
        objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${row.id}/archive.tar`,
      })),
      {
        id: replacementSnapshotId,
        companyId,
        executionWorkspaceId: replacementWorkspaceId,
        sourceOperationId: randomUUID(),
        generation: 1,
        epoch: 1,
        status: "committed" as const,
        deleteAfter: null,
      },
    ];
    await db.insert(executionWorkspaceSnapshots).values(snapshots);
    await db.update(executionWorkspaces).set({
      metadata: { remoteWorkspace: { snapshotId: replacementSnapshotId, epoch: 1, dirty: false } },
    }).where(eq(executionWorkspaces.id, workspaceId));

    let now = start;
    const service = remoteWorkspaceSnapshotRetentionService(db, { storage, now: () => now });
    expect(await service.tick()).toEqual({ checked: 2, pinned: 0, scheduled: 2, deleted: 0, failed: 0, truncated: false });
    now = new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS + 1_000);
    expect(await service.tick()).toEqual({ checked: 2, pinned: 0, scheduled: 0, deleted: 2, failed: 0, truncated: false });

    const rows = new Map((await db.select().from(executionWorkspaceSnapshots)).map(row => [row.id, row]));
    expect(rows.get(originalNewestId)).toMatchObject({ status: "committed", deleteAfter: null });
    expect(rows.get(oldLine[0]!.id)).toMatchObject({ status: "deleted", deleteAfter: null });
    expect(rows.get(oldLine[1]!.id)).toMatchObject({ status: "deleted", deleteAfter: null });
    expect(rows.get(replacementSnapshotId)).toMatchObject({ status: "committed", deleteAfter: null });
    expect(deletedKeys).toHaveLength(2);
  });

  it("still removes superseded generations of a live workspace after the grace", async () => {
    const start = new Date("2026-12-14T15:00:00.000Z");
    const { storage, objects, deletedKeys } = createMemoryStorage();
    const workspaceId = randomUUID();
    const newestId = randomUUID();
    await db.insert(executionWorkspaces).values({
      id: workspaceId,
      companyId,
      mode: "isolated_workspace",
      strategyType: "git_worktree",
      name: "live-workspace",
      status: "active",
      metadata: { remoteWorkspace: { snapshotId: newestId, epoch: 1, dirty: false } },
    });
    const superseded = [
      { id: randomUUID(), generation: 1 },
      { id: randomUUID(), generation: 2 },
    ];
    const keyFor = (id: string) => `${companyId}/workspace-snapshots/${workspaceId}/${id}/archive.tar`;
    const rows: Array<typeof executionWorkspaceSnapshots.$inferInsert> = [
      ...superseded.map(row => ({
        id: row.id,
        companyId,
        executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(),
        generation: row.generation,
        epoch: 1,
        status: "superseded" as const,
        deleteAfter: new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS),
        objectKey: keyFor(row.id),
      })),
      {
        id: newestId,
        companyId,
        executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(),
        generation: 3,
        epoch: 1,
        status: "committed" as const,
        deleteAfter: null,
        objectKey: keyFor(newestId),
      },
    ];
    for (const row of rows) objects.add(row.objectKey!);
    await db.insert(executionWorkspaceSnapshots).values(rows);

    let now = start;
    const service = remoteWorkspaceSnapshotRetentionService(db, { storage, now: () => now });
    expect(await service.tick()).toEqual({ checked: 0, pinned: 0, scheduled: 0, deleted: 0, failed: 0, truncated: false });
    now = new Date(start.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS + 1_000);
    expect(await service.tick()).toEqual({ checked: 2, pinned: 0, scheduled: 0, deleted: 2, failed: 0, truncated: false });
    const afterCleanup = new Map((await db.select().from(executionWorkspaceSnapshots)).map(row => [row.id, row]));
    expect(afterCleanup.get(newestId)).toMatchObject({ status: "committed", deleteAfter: null });
    for (const row of superseded) expect(afterCleanup.get(row.id)).toMatchObject({ status: "deleted", deleteAfter: null });
    expect(deletedKeys.sort()).toEqual(superseded.map(row => keyFor(row.id)).sort());
    expect(objects.has(keyFor(newestId))).toBe(true);
  });

  it("uses execution_workspace_snapshots_cleanup_idx under force_generic_plan with 20,000+ historical snapshots", async () => {
    const now = new Date("2026-12-14T15:00:00.000Z");
    const { storage } = createMemoryStorage();

    const workspacesToInsert: Array<typeof executionWorkspaces.$inferInsert> = [];
    const committedRows: Array<typeof executionWorkspaceSnapshots.$inferInsert> = [];
    const wsIds: string[] = [];

    for (let i = 0; i < 400; i++) {
      const wsId = randomUUID();
      const snapId = randomUUID();
      wsIds.push(wsId);
      workspacesToInsert.push({
        id: wsId,
        companyId,
        mode: "isolated_workspace",
        strategyType: "git_worktree",
        name: `scale-ws-${i}`,
        status: "active",
        metadata: { remoteWorkspace: { snapshotId: snapId, epoch: 1, dirty: false } },
      });
      committedRows.push({
        id: snapId,
        companyId,
        executionWorkspaceId: wsId,
        sourceOperationId: randomUUID(),
        generation: 1000,
        epoch: 1,
        status: "committed",
        deleteAfter: null,
        metadata: { retentionPin: { kind: "operation", operationId: randomUUID() } },
      });
    }
    await db.insert(executionWorkspaces).values(workspacesToInsert);
    await db.insert(executionWorkspaceSnapshots).values(committedRows);

    const historicalDeleted: Array<typeof executionWorkspaceSnapshots.$inferInsert> = [];
    for (let i = 0; i < 16_000; i++) {
      historicalDeleted.push({
        id: randomUUID(),
        companyId,
        executionWorkspaceId: wsIds[i % wsIds.length]!,
        sourceOperationId: randomUUID(),
        generation: 10 + Math.floor(i / wsIds.length),
        epoch: 1,
        status: "deleted",
        deleteAfter: null,
      });
    }
    for (let i = 0; i < historicalDeleted.length; i += 2000) {
      await db.insert(executionWorkspaceSnapshots).values(historicalDeleted.slice(i, i + 2000));
    }

    const futureSuperseded: Array<typeof executionWorkspaceSnapshots.$inferInsert> = [];
    for (let i = 0; i < 4_000; i++) {
      futureSuperseded.push({
        id: randomUUID(),
        companyId,
        executionWorkspaceId: wsIds[i % wsIds.length]!,
        sourceOperationId: randomUUID(),
        generation: 200 + Math.floor(i / wsIds.length),
        epoch: 1,
        status: "superseded",
        deleteAfter: new Date(now.getTime() + (1 + (i % 6)) * 86_400_000),
      });
    }
    for (let i = 0; i < futureSuperseded.length; i += 2000) {
      await db.insert(executionWorkspaceSnapshots).values(futureSuperseded.slice(i, i + 2000));
    }

    await db.execute(sql`ANALYZE execution_workspace_snapshots`);
    await db.execute(sql`ANALYZE execution_workspaces`);

    const captured: Array<{ sql: string; params: unknown[] }> = [];
    const session = (db as unknown as {
      session: { prepareQuery: (query: { sql: string; params: unknown[] }, ...rest: unknown[]) => unknown };
    }).session;
    const origPrepare = session.prepareQuery.bind(session);
    session.prepareQuery = (query, ...rest) => {
      captured.push({ sql: query.sql, params: query.params });
      return origPrepare(query, ...rest);
    };

    const service = remoteWorkspaceSnapshotRetentionService(db, { storage, now: () => now });
    try {
      const tickRes = await service.tick();
      expect(tickRes).toEqual({ checked: 0, pinned: 0, scheduled: 0, deleted: 0, failed: 0, truncated: false });
      const nextAt = await service.nextDeadlineAt();
      expect(nextAt).toBe(now.getTime() + 86_400_000);
    } finally {
      session.prepareQuery = origPrepare;
    }

    expect(captured).toHaveLength(2);

    const client = (db as unknown as {
      $client: {
        begin: <T>(
          fn: (tx: { unsafe: (q: string, params?: unknown[]) => Promise<Array<Record<string, unknown>>> }) => Promise<T>,
        ) => Promise<T>;
      };
    }).$client;
    const { candidatePlan, deadlinePlan } = await client.begin(async tx => {
      await tx.unsafe("SET LOCAL plan_cache_mode = 'force_generic_plan'");
      const candidateRows = await tx.unsafe(`EXPLAIN (ANALYZE, BUFFERS) ${captured[0]!.sql}`, captured[0]!.params);
      const deadlineRows = await tx.unsafe(`EXPLAIN (ANALYZE, BUFFERS) ${captured[1]!.sql}`, captured[1]!.params);
      return {
        candidatePlan: candidateRows.map(row => String(row["QUERY PLAN"])).join("\n"),
        deadlinePlan: deadlineRows.map(row => String(row["QUERY PLAN"])).join("\n"),
      };
    });

    expect(candidatePlan).toContain("execution_workspace_snapshots_cleanup_idx");
    expect(candidatePlan).not.toMatch(/Index Scan using execution_workspace_snapshots_pkey on execution_workspace_snapshots\s+\(/);
    expect(candidatePlan).not.toContain("Seq Scan on execution_workspace_snapshots");
    expect(candidatePlan).toMatch(/on workspace_operations[^\n]*\(never executed\)/);

    expect(deadlinePlan).toContain("execution_workspace_snapshots_cleanup_idx");
    expect(deadlinePlan).not.toContain("Seq Scan on execution_workspace_snapshots");
  }, 60_000);
});
