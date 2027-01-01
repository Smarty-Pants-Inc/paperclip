// test-budget:allow-standalone-db: scan the entire ledger in an isolated database with real encrypted objects.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm, truncate, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  executionWorkspaceSnapshots as snapshots, executionWorkspaces, heartbeatRuns, issues, startEmbeddedPostgresTestDatabase,
  workspaceOperations,
} from "@paperclipai/db";
import { loadRemoteWorkspaceSnapshotRetention } from "../storage/config.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { remoteWorkspaceSnapshotRetentionService as worker } from "./remote-workspace-snapshot-retention.js";
import * as ledger from "./remote-workspace-snapshot-storage.js";
import { requestTaskRetry, taskRetryMutationAllowed } from "./task-retry.js";

let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let root: string;
let storage: ReturnType<typeof createStorageService>;
const companyId = randomUUID(), actorId = randomUUID();
const originalKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
const start = new Date("2031-02-01T00:00:00Z"), due = new Date("2031-02-08T01:00:00Z");

beforeAll(async () => {
  pg = await startEmbeddedPostgresTestDatabase("snapshot-protection-", { localOnly: true });
  db = createDb(pg.connectionString);
  root = await mkdtemp(path.join(tmpdir(), "snapshot-protection-"));
  process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
  storage = createStorageService(createLocalDiskStorageProvider(root));
  await db.insert(companies).values({ id: companyId, name: "Workspace", issuePrefix: "WORK" });
  await db.insert(authUsers).values({ id: actorId, name: "Owner", email: "owner@example.invalid", createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companyMemberships).values({ principalType: "user", principalId: actorId, companyId, membershipRole: "owner" });
}, 120_000);

afterAll(async () => {
  if (originalKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  else process.env.PAPERCLIP_SECRETS_MASTER_KEY = originalKey;
  await pg?.cleanup();
  if (root) await rm(root, { recursive: true, force: true });
});

const row = async (id: string) => (await db.select().from(snapshots).where(eq(snapshots.id, id)))[0]!;
const update = (id: string, patch: Partial<typeof snapshots.$inferInsert>) =>
  db.update(snapshots).set(patch).where(eq(snapshots.id, id));
const sweep = (at = due) => worker(db, { storage, now: () => at, mode: "on", batchSize: 100 }).tick();

async function save(workspaceId = randomUUID(), generation = 1, parentSnapshotId?: string, runId?: string) {
  const operationId = randomUUID();
  const { id } = await ledger.beginWorkspaceSnapshot(db, {
    companyId, workspaceId, generation, epoch: generation, parentSnapshotId, operationId, runId,
  });
  const bytes = randomBytes(96), archivePath = path.join(root, id);
  await writeFile(archivePath, bytes);
  const scope = { companyId, workspaceId, snapshotId: id };
  const { objectKey } = await ledger.uploadWorkspaceSnapshot({ db, storage, ...scope, archivePath,
    manifestDigest: createHash("sha256").update(bytes).digest("hex") });
  await update(id, { status: "committed", deleteAfter: null });
  return { ...scope, id, bytes, objectKey, operationId };
}

async function restore(saved: Awaited<ReturnType<typeof save>>) {
  const targetPath = path.join(root, randomUUID());
  const reference = await ledger.getWorkspaceSnapshot(db, saved);
  expect(reference).not.toBeNull();
  await ledger.loadWorkspaceSnapshotArchive({ storage, reference: reference!, targetPath, bypassCache: true });
  expect(await readFile(targetPath)).toEqual(saved.bytes);
}

it.each(["superseded", "delete_requested", "cleanup retry", "publication deadline"] as const)(
  "recovers the last published archive from a legacy %s", async state => {
    const saved = await save();
    await update(saved.id, {
      status: state === "publication deadline" ? "committed" : state === "superseded" ? state : "delete_requested",
      deleteAfter: state === "publication deadline" ? due : start,
      lastError: state === "cleanup retry" ? "snapshot_cleanup_failed" : null,
    });
    await sweep(start);
    expect(await row(saved.id)).toMatchObject({ status: "committed", deleteAfter: null, lastError: null });
    await sweep();
    await restore(saved);
  },
);

it.each(["missing HEAD", "incomplete", "missing key"] as const)("keeps a sole save with %s", async fault => {
  const saved = await save();
  if (fault === "missing HEAD") await rm(path.join(root, saved.objectKey));
  else await update(saved.id, fault === "incomplete" ? { sha256: null } : { objectKey: null });
  await sweep(start);
  expect(await row(saved.id)).toMatchObject({ status: "committed", deleteAfter: null });
  await sweep();
  expect(await row(saved.id)).toMatchObject({ status: "committed", deleteAfter: null });
  if (fault !== "missing HEAD") expect((await storage.headObject(companyId, saved.objectKey)).exists).toBe(true);
});

it.each(["missing", "unrelated", "truncated", "corrupt", "unreadable", "incomplete"] as const)(
  "rechecks a scheduled parent's now %s replacement", async fault => {
    const older = await save();
    const newer = await save(older.workspaceId, 2, older.id);
    await sweep(start);
    expect((await row(older.id)).status).toBe("superseded");
    const file = path.join(root, newer.objectKey);
    if (fault === "missing") await rm(file);
    if (fault === "unrelated") await update(newer.id, { parentSnapshotId: null });
    if (fault === "truncated") await truncate(file, 10);
    if (fault === "corrupt") await writeFile(file, randomBytes((await row(newer.id)).byteSize!));
    if (fault === "unreadable") await update(newer.id, { key: (await row(older.id)).key });
    if (fault === "incomplete") await update(newer.id, { manifestDigest: null });
    await sweep();
    expect(await row(older.id)).toMatchObject({ status: "committed", deleteAfter: null });
    await restore(older);
  },
);

it("rechecks after claim when the replacement loses its key in the claim transaction", async () => {
  const old = await save(), next = await save(old.workspaceId, 2, old.id);
  await update(old.id, { status: "superseded", deleteAfter: start });
  // PostgreSQL commits both changes together; a check before claiming cannot see the loss.
  await db.execute(sql.raw(`create function lose_key() returns trigger language plpgsql as $$
    begin update execution_workspace_snapshots set key = null where id = '${next.id}'; return new; end $$`));
  await db.execute(sql.raw(`create trigger on_claim after update of status on execution_workspace_snapshots
    for each row when (new.id = '${old.id}' and new.status = 'delete_requested') execute function lose_key()`));
  await sweep();
  expect((await row(next.id)).key).toBeNull();
  expect(await row(old.id)).toMatchObject({ status: "committed", deleteAfter: null });
  await restore(old);
});

it("accepts a verified descendant across a deleted intermediate generation", async () => {
  const old = await save(), middle = await save(old.workspaceId, 2, old.id);
  const latest = await save(old.workspaceId, 3, middle.id);
  await update(middle.id, { status: "deleted" });
  await update(old.id, { status: "superseded", deleteAfter: start });
  await sweep();
  expect((await row(old.id)).status).toBe("deleted");
  await restore(latest);
});

it("does not infer retirement from a failed upload; an owner writes a bound receipt before release", async () => {
  const saved = await save();
  await db.insert(workspaceOperations).values({ id: saved.operationId, companyId, phase: "remote_workspace_snapshot",
    status: "failed", metadata: { retiredSave: { schema: "paperclip.remote-workspace-retired-save.v1" } } });
  await sweep(start);
  expect(await row(saved.id)).toMatchObject({ status: "committed", deleteAfter: null });
  const scope = { companyId, workspaceId: saved.workspaceId, snapshotId: saved.id, actorId };
  await expect(ledger.retireWorkspaceSnapshot(db, { ...scope, actorId: "not-owner" })).rejects.toThrow("retirement_not_authorized");
  await ledger.retireWorkspaceSnapshot(db, scope);
  const [receipt] = await db.select().from(activityLog).where(eq(activityLog.entityId, saved.id));
  expect(receipt).toMatchObject({ companyId, actorId, actorType: "user", action: "workspace.snapshot_retired",
    createdAt: expect.any(Date), details: { workspaceId: saved.workspaceId, snapshotId: saved.id } });
  const other = await save();
  await update(other.id, { metadata: { retirementActivityId: receipt!.id } });
  await sweep(start);
  expect((await row(saved.id)).status).toBe("superseded");
  expect(await row(other.id)).toMatchObject({ status: "committed", deleteAfter: null });
  await sweep();
  expect((await row(saved.id)).status).toBe("deleted");
  expect((await storage.headObject(companyId, saved.objectKey)).exists).toBe(false);
});

it.each(["authorized Retry", "closed persisted source", "closed scheduled retry"] as const)(
  "holds a predecessor for %s and releases its original deadline", async kind => {
    const agentId = randomUUID(), issueId = randomUUID(), source = randomUUID(), retry = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: kind, adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: kind, status: "in_progress", assigneeAgentId: agentId });
    const saved = await save(randomUUID(), 1, undefined, source);
    const latest = await save(saved.workspaceId, 2, saved.id);
    await update(saved.id, { status: "superseded", deleteAfter: start });
    const shared = { companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue", runtimeMode: "native" } as const;
    await db.insert(heartbeatRuns).values([
      { ...shared, id: source, status: "failed", createdAt: new Date("2031-01-01Z"), finishedAt: new Date("2031-01-02Z"),
        runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: saved.workspaceId,
          leaseId: randomUUID(), providerLeaseId: "lease", remoteCwd: "/test", epoch: 1, state: "saved", snapshotId: saved.id } } },
      { ...shared, id: retry, retryOfRunId: source, createdAt: new Date("2031-01-03Z"),
        ...(kind === "closed scheduled retry" ? { status: "scheduled_retry" } : { status: "failed", finishedAt: new Date("2031-01-04Z") }) },
    ]);
    const destination = randomUUID();
    if (kind === "authorized Retry") {
      const input = { companyId, issueId, actorId, actorSource: "session" as const };
      expect(await taskRetryMutationAllowed(db, input)).toBe(true);
      const receipt = await requestTaskRetry({ db, ...input, idempotencyKey: randomUUID(), observedRunId: retry });
      expect(receipt.accepted).toBe(true);
      expect(receipt.requestId).toBeTruthy();
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.requestId!));
      expect(wake).toMatchObject({ status: "deferred_issue_execution", requestedByActorId: actorId,
        payload: { taskRetry: { sourceRunId: retry, generationId: receipt.requestId } } });
    } else {
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
      if (kind === "closed persisted source") await db.insert(executionWorkspaces).values({
        companyId, id: destination, name: "Recovery", sourceIssueId: issueId, mode: "isolated_workspace",
        strategyType: "git_worktree", metadata: { remoteWorkspaceRecoverySourceRunIds: [retry] },
      });
    }
    await sweep();
    expect(await row(saved.id)).toMatchObject({ status: "superseded", deleteAfter: null,
      metadata: { retentionPin: { kind: "run", runId: source }, retentionDueAt: start.toISOString() } });
    await restore(saved);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
    if (kind === "authorized Retry") {
      // The durable receipt, not just eligibility for a future Retry on an open task, protects the predecessor.
      await sweep();
      await restore(saved);
      await db.update(agentWakeupRequests).set({ status: "skipped", finishedAt: due }).where(eq(agentWakeupRequests.agentId, agentId));
    }
    if (kind === "closed scheduled retry") {
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: due }).where(eq(heartbeatRuns.id, retry));
    }
    await db.update(executionWorkspaces).set({ metadata: {} }).where(eq(executionWorkspaces.id, destination));
    await sweep();
    expect((await row(saved.id)).status).toBe("deleted");
    await restore(latest);
  },
);

it("does no work or scheduling when retention is unset", async () => {
  const saved = await save();
  await update(saved.id, { status: "superseded", deleteAfter: start });
  expect(loadRemoteWorkspaceSnapshotRetention({}).mode).toBe("off");
  const disabled = worker(db, { storage, now: () => due });
  expect(await disabled.nextDeadlineAt()).toBeNull();
  expect((await disabled.tick()).checked).toBe(0);
  expect((await row(saved.id)).status).toBe("superseded");
});
