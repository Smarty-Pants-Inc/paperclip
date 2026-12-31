// test-budget:allow-standalone-db: the end of an unfinished upload needs the real ledger, its triggers, the object store and the recovery script together.
import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, executionWorkspaces, executionWorkspaceSnapshots as snapshots, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { sandboxedTasks } from "../__tests__/helpers/sandboxed-workspace-tasks.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "./recovery/ownership-invariant-report.js";
import { OWNABLE_KINDS } from "./recovery/ownership-registry.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { notifyRemoteWorkspaceSnapshots, registerRemoteWorkspaceSnapshotRetentionWork, remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";

const exec = promisify(execFile), DAY = 86_400_000, MINUTE = 60_000;
const script = fileURLToPath(new URL("../../scripts/recover-unfinished-workspace-save.ts", import.meta.url));
const ONLY_HERE = "only in the unfinished upload\n";

describe("an unfinished upload that needs a base", () => {
  const boxes = sandboxedTasks("unfinished-upload-"), { task, save, object, requests } = boxes;
  let db: typeof boxes.db;
  beforeAll(() => { ({ db } = boxes); });

  type Left = { at: "reserved" | "sent" | "uploaded"; boundary?: string };
  /** A task with one whole save, and a next run in the same box whose save was begun and not finished. */
  async function unfinished(leave: Left = { at: "uploaded" }) {
    const work = await task(), first = await work.start(), large = randomBytes(256 * 1024);
    await fs.writeFile(path.join(first.root, "large.bin"), large);
    const base = (await first.save()).snapshotId, run = await work.start(first.providerLeaseId);
    await fs.writeFile(path.join(run.root, "only-here.txt"), ONLY_HERE);
    const upload = await run.saveAgainstBase({ leave }), row = await save(upload);
    expect(row).toMatchObject({ status: leave.at === "uploaded" ? "uploaded" : "pending", baseSnapshotId: base });
    const keys = ((row.metadata?.uploads ?? []) as Array<{ objectKey: string }>).map(attempt => attempt.objectKey);
    // Other tests left their saves in the same database, but in stores that are gone.
    await db.update(snapshots).set({ status: "deleted", deleteAfter: null }).where(sql`${snapshots.companyId} <> ${work.companyId} and ${snapshots.baseSnapshotId} is not null`);
    await db.update(snapshots).set({ status: "deleted", deleteAfter: null }).where(sql`${snapshots.companyId} <> ${work.companyId}`);
    return { ...work, base, run, upload, row, large, stored: async () => (await Promise.all(keys.map(key => boxes.storage.headObject(work.companyId, key)))).map(head => head.exists) };
  }
  type Work = Awaited<ReturnType<typeof unfinished>>;
  /** The run was lost before it could finish that upload, and a recovery saves its folder. That save is always whole, in a row of its own: the folder can be another one by now. */
  const savedAfterLoss = (work: Work) => work.run.save({ recovers: true });
  /** The run failed and its box is gone. The task goes on from its last published save, as another run in a new box. */
  async function goesOnWithout(work: Work) {
    const endRun = () => db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, work.run.runId));
    const workspace = await work.workspace(), { epoch, location, snapshotId } = readRemoteWorkspaceAuthority(workspace.metadata)!;
    await endRun();
    await db.transaction(tx => abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: work.companyId, workspaceId: workspace.id, runId: work.run.runId, epoch, snapshotId, location: location! }));
    const next = await work.start();
    expect(await fs.readdir(next.root)).not.toContain("only-here.txt");
    await fs.writeFile(path.join(next.root, "next.txt"), "the next run was here\n");
    return (await next.save()).snapshotId;
  }
  const after = (at: Date | null, ms: number) => new Date(at!.getTime() + ms);
  const worker = (at: Date, mode: "on" | "dry-run" = "on") => remoteWorkspaceSnapshotRetentionService(db, { storage: boxes.storage, mode, now: () => at });
  /** The cleanup worker at a time of its own, page by page. It returns how many it could not finish, and when it wants to run again. */
  async function cleanUp(at: Date, mode?: "on" | "dry-run") {
    const service = worker(at, mode); let failed = 0;
    for (;;) {
      const page = await service.tick(); failed += page.failed;
      if (!page.truncated) return { failed, next: await service.nextDeadlineAt() };
    }
  }
  const reports = (work: Work) => db.select().from(activityLog).where(and(eq(activityLog.companyId, work.companyId), eq(activityLog.action, "workspace.unfinished_upload_expiring")));
  const reconcile = () => runOwnershipReconciliationPass(db, { state: createOwnershipReportState(),
    kinds: OWNABLE_KINDS.filter(kind => ["remote_snapshot_save", "remote_snapshot_ledger"].includes(kind.id)) });
  /** Runs the operator's script as he does: a process of its own, with the server's database, store and key. */
  async function recover(companyId: string, snapshotId: string, folder: string) {
    const env = { ...process.env, PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
      PAPERCLIP_STORAGE_S3_ENDPOINT: boxes.endpoint, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", PAPERCLIP_STORAGE_S3_PREFIX: "" };
    return exec(process.execPath, ["--import", "tsx", script, "--company-id", companyId, "--snapshot-id", snapshotId, "--folder", folder],
      { cwd: path.dirname(path.dirname(script)), env }).then(({ stdout, stderr }) => ({ code: 0, stdout, stderr }), (error: { code: number; stdout: string; stderr: string }) => error);
  }

  it.each<[string, Left]>([["the final save, uploaded", { at: "uploaded" }], ["the final save, sent", { at: "sent" }],
    ["a checkpoint, uploaded", { at: "uploaded", boundary: "repository:one:abc" }], ["a checkpoint, sent", { at: "sent", boundary: "repository:one:abc" }]])(
    "stays when its run saves whole while a file is missing from its box, until it has been reported (%s)", async (_, leave) => {
    const work = await unfinished(leave), file = path.join(work.run.root, "only-here.txt"), away = path.join(boxes.directory, randomUUID());
    // A box that has just been woken can lack a file for a while. The new save has none of it, and it is the current one.
    await fs.writeFile(path.join(work.run.root, "second.txt"), "written after the upload\n"); await fs.rename(file, away);
    const { snapshotId } = await savedAfterLoss(work); await fs.rename(away, file);
    await reconcile();
    const baseDue = (await save(work.base)).deleteAfter!, end = after(work.row.createdAt, 90 * DAY);
    for (const at of [after(work.row.deleteAfter, 1), after(baseDue, 1), after(end, -MINUTE)]) await cleanUp(at);
    expect([await work.stored(), await (await object(work.base)).exists()]).toEqual([[true], true]);
    const next = await work.start();
    expect(await fs.readdir(next.root)).toContain("second.txt"); expect(await fs.readdir(next.root)).not.toContain("only-here.txt");
    if (leave.at === "uploaded") {
      const folder = path.join(boxes.directory, randomUUID());
      expect(await recover(work.companyId, work.upload, folder)).toMatchObject({ code: 0 });
      expect(await fs.readFile(path.join(folder, "files", "only-here.txt"), "utf8")).toBe(ONLY_HERE);
    }

    await cleanUp(end);
    expect(await reports(work)).toHaveLength(1); expect(await work.stored()).toEqual([true]);
    await cleanUp(after(end, 7 * DAY));
    for (const id of [work.upload, work.base]) expect((await save(id)).status).toBe("deleted");
    expect(await work.stored()).toEqual([false]); expect(await (await object(work.base)).exists()).toBe(false);
    expect([(await save(snapshotId)).status, await (await object(snapshotId)).exists()]).toEqual(["committed", true]);
  }, 240_000);

  it.each(["uploaded", "sent"] as const)("is kept for 90 days, reported, and can be got back until it goes seven days later (%s)", async at => {
    const work = await unfinished({ at }), published = await goesOnWithout(work), baseDue = (await save(work.base)).deleteAfter!;
    await reconcile();
    const end = after(work.row.createdAt, 90 * DAY);
    // The base's own deadline passes on the way. It stays with the upload, and its deadline is on record.
    for (const day of [8, 60, 89]) expect(await cleanUp(after(work.row.createdAt, day * DAY))).toMatchObject({ failed: 0, next: end.getTime() });
    expect(await save(work.upload)).toEqual(work.row);
    expect(await save(work.base)).toMatchObject({ status: "superseded", metadata: { retentionDueAt: baseDue.toISOString() } });
    await cleanUp(end, "dry-run");
    expect(await save(work.upload)).toEqual(work.row); expect(await reports(work)).toEqual([]);

    const last = after(end, 7 * DAY);
    expect(await cleanUp(end)).toEqual({ failed: 0, next: last.getTime() });
    const [report, ...more] = await reports(work);
    expect(more).toEqual([]);
    expect(report).toMatchObject({ actorType: "system", entityType: "execution_workspace_snapshot", entityId: work.upload, details: { snapshotId: work.upload, baseSnapshotId: work.base,
      issueId: work.issueId, byteSize: expect.any(Number), begunAt: work.row.createdAt.toISOString(), deleteAfter: last.toISOString() } });
    expect(JSON.stringify(report)).not.toMatch(/only-here|large\.bin|\.pcws/);
    await cleanUp(after(last, -MINUTE));
    expect(await work.stored()).toEqual([true]); expect(await reports(work)).toHaveLength(1);

    // The way back. It changes nothing in the database or the store, and what it says names no key, no stored path and no content.
    const folder = path.join(boxes.directory, randomUUID()), before = await save(work.upload), written = requests("PUT", "DELETE");
    const { code, stdout, stderr } = await recover(work.companyId, work.upload, folder);
    expect({ code, stderr }).toEqual({ code: 0, stderr: "" });
    expect(JSON.parse(stdout)).toEqual({ snapshotId: work.upload, workspaceId: work.row.executionWorkspaceId, baseSnapshotId: work.base,
      begunAt: work.row.createdAt.toISOString(), entries: expect.any(Number), files: path.join(folder, "files") });
    expect(await fs.readdir(folder)).toEqual(["files"]);
    expect(await fs.readFile(path.join(folder, "files", "only-here.txt"), "utf8")).toBe(ONLY_HERE);
    expect(createHash("sha256").update(await fs.readFile(path.join(folder, "files", "large.bin"))).digest("hex")).toBe(createHash("sha256").update(work.large).digest("hex"));
    expect(await save(work.upload)).toEqual(before); expect(requests("PUT", "DELETE")).toBe(written);

    await cleanUp(last);
    for (const id of [work.upload, work.base]) expect((await save(id)).status).toBe("deleted");
    expect(await work.stored()).toEqual([false]); expect(await (await object(work.base)).exists()).toBe(false);
    expect([(await save(published)).status, await (await object(published)).exists()]).toEqual(["committed", true]);
    expect(await recover(work.companyId, work.upload, path.join(boxes.directory, randomUUID()))).toMatchObject({ code: 1, stdout: "", stderr: "remote_workspace_recovery_save_deleted\n" });
  }, 240_000);

  it.each<[string, (work: Work, newer: string) => Promise<unknown>, ((work: Work) => Promise<unknown>)?]>([
    ["only confirms the current one", async (work, newer) => expect(newer).toBe(work.base), work => fs.rm(path.join(work.run.root, "only-here.txt"))],
    ["was made in another folder", work => db.update(snapshots).set({ epoch: work.row.epoch - 1 }).where(eq(snapshots.id, work.upload))],
    ["the store has lost since", async (work, newer) => {
      await (await object(newer)).remove(); boxes.restart();
      // The next start looks for it in vain and goes on from the save before it.
      const next = await work.start();
      expect(await fs.readdir(next.root)).not.toContain("only-here.txt");
      await fs.writeFile(path.join(next.root, "next.txt"), "the next run was here\n"); await next.save();
      expect((await save(newer)).status).toBe("committed");
    }],
    ["was given up by its owner", (_, newer) => db.update(snapshots).set({ metadata: sql`coalesce(${snapshots.metadata}, '{}'::jsonb) || ${JSON.stringify({ retirementActivityId: randomUUID() })}::jsonb` }).where(eq(snapshots.id, newer))],
    ["is older", work => db.update(snapshots).set({ generation: work.row.generation + 100 }).where(eq(snapshots.id, work.upload))],
  ])("is not ended early by a whole save of its run that %s", async (_, change, before) => {
    const work = await unfinished(); await before?.(work);
    const { snapshotId } = await savedAfterLoss(work);
    await change(work, snapshotId);
    await reconcile(); await cleanUp(after(work.row.createdAt, 60 * DAY));
    expect([(await save(work.upload)).status, await work.stored(), await (await object(work.base)).exists()]).toEqual(["uploaded", [true], true]);
    const end = after(work.row.createdAt, 90 * DAY);
    await cleanUp(end);
    expect(await reports(work)).toHaveLength(1);
    await cleanUp(after(end, 7 * DAY));
    expect([(await save(work.upload)).status, await work.stored()]).toEqual(["deleted", [false]]);
  }, 180_000);

  async function retry(work: Work, retryOfRunId: string, status: string) {
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, work.run.runId)), id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId: work.companyId, agentId: source!.agentId, nativeIssueId: work.issueId, runtimeMode: "native", status, retryOfRunId });
    return { id, end: () => db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id)) };
  }
  it.each<[string, (work: Work) => Promise<() => Promise<unknown>>]>([
    ["an open recovery", async work => {
      const [action] = await db.insert(issueRecoveryActions).values({ companyId: work.companyId, sourceIssueId: work.issueId, kind: "workspace_restore", ownerType: "board",
        cause: "workspace_restore", fingerprint: randomUUID(), nextAction: "none", evidence: {} }).returning();
      return () => db.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, action!.id));
    }],
    ["an open recovery of its run, whose task only works in another task's workspace,", async work => {
      const parent = randomUUID();
      await db.insert(issues).values({ id: parent, companyId: work.companyId, title: "The workspace's own task", status: "in_progress" });
      await db.update(executionWorkspaces).set({ sourceIssueId: parent }).where(eq(executionWorkspaces.id, work.row.executionWorkspaceId));
      // It names the run and no save, as the one does that a failed run opens.
      const [action] = await db.insert(issueRecoveryActions).values({ companyId: work.companyId, sourceIssueId: work.issueId, kind: "active_run_watchdog", ownerType: "board",
        cause: "native_workspace_finalize_failed", fingerprint: randomUUID(), nextAction: "none", evidence: { runId: work.run.runId, coordinatorAttempt: 3 } }).returning();
      return () => db.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, action!.id));
    }],
    ["a waiting Retry of its run", async work => (await retry(work, work.run.runId, "queued")).end],
    ["a waiting Retry of a Retry of its run", async work => (await retry(work, (await retry(work, work.run.runId, "failed")).id, "scheduled_retry")).end],
  ])("stays as long as %s holds it, before the report and after it", async (_, hold) => {
    const work = await unfinished(); await goesOnWithout(work);
    const end = after(work.row.createdAt, 90 * DAY), release = await hold(work);
    await cleanUp(end);
    expect(await reports(work)).toEqual([]);
    await release(); await cleanUp(after(end, DAY));
    expect(await reports(work)).toHaveLength(1);
    const releaseAgain = await hold(work);
    await cleanUp(after(end, 30 * DAY));
    expect([(await save(work.upload)).status, await work.stored(), await (await object(work.base)).exists()]).toEqual(["uploaded", [true], true]);
    await releaseAgain(); await cleanUp(after(end, 31 * DAY));
    expect([(await save(work.upload)).status, (await save(work.base)).status]).toEqual(["deleted", "deleted"]);
    expect(await reports(work)).toHaveLength(1);
  }, 240_000);

  it("is reported and let go by a pass over its own workspace, and never by a pass over another one", async () => {
    const work = await unfinished(); await goesOnWithout(work);
    const other = await task(); await (await other.start()).save();
    const [mine, elsewhere] = [work.row.executionWorkspaceId, (await other.workspace()).id], end = after(work.row.createdAt, 90 * DAY);
    const pass = async (at: Date, workspaceId: string) => { const { failed, truncated } = await worker(at).tick(undefined, { workspaceIds: [workspaceId] }); return { failed, truncated }; };
    const done = { failed: 0, truncated: false };
    expect(await pass(end, elsewhere)).toEqual(done); expect(await reports(work)).toEqual([]);
    // A pass over another workspace doesn't move the time of this one's report either.
    const service = worker(end); await service.tick(undefined, { workspaceIds: [elsewhere] });
    expect(await service.nextDeadlineAt()).toBeLessThanOrEqual(end.getTime());
    expect(await pass(end, mine)).toEqual(done); expect(await reports(work)).toHaveLength(1);
    const last = after(end, 7 * DAY);
    expect(await pass(last, elsewhere)).toEqual(done); expect(await work.stored()).toEqual([true]);
    await pass(last, mine); expect(await work.stored()).toEqual([false]);
  }, 180_000);

  it("is let go on its day when the report came from a pass over its own workspace, on a server where nothing else happens", async () => {
    const work = await unfinished();
    // Nothing else has a date here: the base is still the workspace's own save, and the empty one that it replaced is gone.
    await db.update(snapshots).set({ status: "deleted", deleteAfter: null }).where(and(eq(snapshots.companyId, work.companyId), eq(snapshots.status, "superseded")));
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, work.run.runId));
    await db.update(snapshots).set({ createdAt: new Date(Date.now() - 91 * DAY) }).where(eq(snapshots.id, work.upload));
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId: work.companyId, sourceIssueId: work.issueId, kind: "workspace_restore", ownerType: "board",
      cause: "workspace_restore", fingerprint: randomUUID(), nextAction: "none", evidence: {} }).returning();
    const service = remoteWorkspaceSnapshotRetentionService(db, { storage: boxes.storage, mode: "on" });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
    const { ready } = registerRemoteWorkspaceSnapshotRetentionWork(coordinator, service, () => undefined, { coalesceMs: 1 });
    try {
      await ready; expect(await reports(work)).toEqual([]);
      await db.transaction(async tx => {
        await tx.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, hold!.id));
        await notifyRemoteWorkspaceSnapshots(tx, `workspace:${work.row.executionWorkspaceId}`);
      });
      await vi.waitFor(async () => expect(await reports(work)).toHaveLength(1), { timeout: 30_000, interval: 50 });
      await vi.waitFor(async () => expect(coordinator.nextWakeAt()).toBe((await save(work.upload)).deleteAfter!.getTime()), { timeout: 10_000, interval: 50 });
    } finally { await coordinator.stop(); }
  }, 180_000);

  it("stays while its report can't be saved, and its seven days begin with the report", async () => {
    const work = await unfinished(); await goesOnWithout(work);
    const end = after(work.row.createdAt, 90 * DAY);
    await db.execute(sql`create function refuse_upload_report() returns trigger language plpgsql as $$ begin raise exception 'refused by the test'; end $$`);
    await db.execute(sql`create trigger refuse_upload_report before insert on activity_log for each row when (new.action = 'workspace.unfinished_upload_expiring') execute function refuse_upload_report()`);
    try {
      for (const day of [0, 10, 30]) {
        const at = after(end, day * DAY);
        // It tries again a quarter of an hour later.
        expect(await cleanUp(at)).toEqual({ failed: 1, next: at.getTime() + 15 * MINUTE });
      }
      expect([(await save(work.upload)).status, await work.stored(), await (await object(work.base)).exists()]).toEqual(["uploaded", [true], true]);
    } finally {
      await db.execute(sql`drop trigger refuse_upload_report on activity_log`); await db.execute(sql`drop function refuse_upload_report()`);
    }
    const reported = after(end, 31 * DAY);
    expect(await cleanUp(reported)).toEqual({ failed: 0, next: reported.getTime() + 7 * DAY });
    await cleanUp(after(reported, 7 * DAY - MINUTE));
    expect(await work.stored()).toEqual([true]);
    await cleanUp(after(reported, 7 * DAY));
    expect(await work.stored()).toEqual([false]);
  }, 180_000);

  it("holds nothing without an upload on record once its run has ended", async () => {
    const work = await unfinished({ at: "reserved" });
    await reconcile(); await cleanUp(after(work.row.createdAt, 60 * DAY));
    // Its run is still going, so an upload can come.
    expect(await save(work.upload)).toEqual(work.row);
    await goesOnWithout(work); await reconcile();
    expect(await save(work.upload)).toMatchObject({ status: "deleted", metadata: { abandonedUpload: { uploadAttempted: false } } });
    await cleanUp((await save(work.base)).deleteAfter!);
    expect((await save(work.base)).status).toBe("deleted");
    expect(await reports(work)).toEqual([]);
  }, 180_000);

  it("leaves its run free to save whole after it is gone", async () => {
    const work = await unfinished(), end = after(work.row.createdAt, 90 * DAY);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, work.run.runId));
    await cleanUp(end); await cleanUp(after(end, 7 * DAY));
    expect((await save(work.upload)).status).toBe("deleted");
    // The base is still the workspace's own save, so it stays.
    expect([(await save(work.base)).status, await (await object(work.base)).exists()]).toEqual(["committed", true]);
    expect(await save((await savedAfterLoss(work)).snapshotId)).toMatchObject({ status: "committed", baseSnapshotId: null, parentSnapshotId: work.base });
  }, 180_000);

  it("is opened by the script only for its own company, whole, and into an empty folder", async () => {
    const work = await unfinished(), folder = () => path.join(boxes.directory, randomUUID()), full = folder();
    const refused = async (name: string, companyId = work.companyId, snapshotId = work.upload, into = folder()) => {
      expect(await recover(companyId, snapshotId, into)).toMatchObject({ code: 1, stdout: "", stderr: `${name}\n` });
      // Nothing of the save stays behind, not even a part.
      if (into !== full) expect(await fs.readdir(into)).toEqual([]);
    };
    await refused("remote_workspace_recovery_save_not_found", randomUUID());
    await refused("remote_workspace_recovery_save_not_an_unfinished_upload", work.companyId, work.base);
    await fs.mkdir(full); await fs.writeFile(path.join(full, "mine.txt"), "mine");
    await refused("remote_workspace_recovery_folder_not_empty", work.companyId, work.upload, full);
    expect(await fs.readdir(full)).toEqual(["mine.txt"]);
    const own = await object(work.upload), good = await own.read(), bad = Buffer.from(good); bad[bad.length - 40]! ^= 1;
    await own.write(bad); await refused("remote_workspace_snapshot_delta_invalid"); await own.write(good);
    await (await object(work.base)).remove(); await refused("remote_workspace_snapshot_base_invalid");
  }, 240_000);
});
