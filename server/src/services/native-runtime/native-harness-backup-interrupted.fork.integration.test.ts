// Fork suite: a server that stops between a session save's upload and its publication leaves the whole object behind a
// `pending` row. The session's next run must get that turn back, not the one before it, and must never publish a save
// that its own writer could not. Real Postgres, a real object store on disk and real session files; every case goes
// through the save and the restore a run uses.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it } from "vitest";
import { activityLog, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations,
  nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { createNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";

describeEmbeddedPostgres("a session save interrupted before it was confirmed", () => {
  const environment = nativeRestartFixture();
  const env = { key: process.env.PAPERCLIP_SECRETS_MASTER_KEY, state: process.env.PAPERCLIP_RUNNER_STATE_DIR };
  const homes: string[] = [];
  const restoreEnv = (name: string, value: string | undefined) => { if (value === undefined) delete process.env[name]; else process.env[name] = value; };
  beforeEach(() => {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = "51".repeat(32);
    process.env.PAPERCLIP_RUNNER_STATE_DIR = join(environment.current.runtimeRoot, "session-state");
  });
  afterEach(async () => {
    restoreEnv("PAPERCLIP_SECRETS_MASTER_KEY", env.key); restoreEnv("PAPERCLIP_RUNNER_STATE_DIR", env.state);
    for (const home of homes.splice(0)) await removeNativeHarnessBackup(home);
  });

  function session() {
    const storage = createStorageService(createLocalDiskStorageProvider(join(environment.current.runtimeRoot, "durable-objects")));
    const scopeId = randomUUID();
    return { storage, sessionId: randomUUID(), scopeId, scopeDigest: createHash("sha256").update(scopeId).digest("hex"), runnerInstanceId: randomUUID() };
  }
  type Session = ReturnType<typeof session>;

  /** One turn of the session: its run, and its session files ready to be saved. */
  async function turn(s: Session, text: string, lifecycle = "suspended") {
    const { companyId, successor } = environment.current;
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    await db.update(heartbeatRuns).set({ nativeSessionId: s.sessionId, runnerInstanceId: s.runnerInstanceId }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner: "session-writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const home = join(process.env.PAPERCLIP_RUNNER_STATE_DIR!, s.scopeDigest), root = join(home, "failover-backups", "current"); homes.push(home);
    await removeNativeHarnessBackup(root);
    await mkdir(join(root, "runner"), { recursive: true });
    await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ runId, lifecycle }));
    await writeFile(join(root, "runner", "session.jsonl"), text);
    const manifest = { schema: "paperclip.native-harness-backup.v1", normalizedSessionId: s.sessionId, runnerInstanceId: s.runnerInstanceId,
      sourceProviderLeaseId: `box-${runId}`, completedAt: new Date().toISOString(), text };
    await writeFile(join(root, "manifest.json"), JSON.stringify(manifest));
    const save = async (storage: StorageService = s.storage, preCopy?: { providerLeaseId: string }) => persistNativeHarnessBackup({ db, storage,
      owner: await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId }), scopeDigest: s.scopeDigest, root,
      ...(preCopy ? { inactiveSource: { ...preCopy, normalizedSessionId: s.sessionId, runnerInstanceId: s.runnerInstanceId } } : {}) });
    const finish = async () => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: run!.completionContractId!,
        serverFingerprint: runId, schemaStatus: "accepted", resultJson: { summary: text }, canonicalSha256: runId }).returning();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(nativeRunFinalizations).set({ phase: "committed", resultId: result!.id, leaseOwner: null, leaseExpiresAt: null })
        .where(eq(nativeRunFinalizations.runId, runId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    };
    return { db, companyId, runId, issueId, root, manifest, save, finish };
  }
  type Turn = Awaited<ReturnType<typeof turn>>;

  /** The store as the server left it: the upload is answered, and the server is gone before the check reads a byte. */
  const stopsAfterUpload = (storage: StorageService): StorageService => ({ ...storage, putFile: input => storage.putFile(input),
    getObject: async () => { throw new Error("server stopped"); } });
  const stopsBeforeUpload = (storage: StorageService): StorageService => ({ ...storage,
    putFile: async () => { throw new Error("server stopped"); } });

  /** The session's next run on the same task, before its provider starts. `bootId` is the server that runs it. */
  async function nextRun(after: Turn, bootId = randomUUID() as string) {
    const runId = randomUUID();
    await after.db.insert(heartbeatRuns).values({ id: runId, companyId: after.companyId, agentId: environment.current.agentId,
      issueId: after.issueId, nativeIssueId: after.issueId, status: "running", runtimeMode: "native" });
    await after.db.insert(nativeRunFinalizations).values({ runId, companyId: after.companyId, issueId: after.issueId, phase: "observed",
      controllerBootId: bootId, controllerGeneration: 1, leaseOwner: "next-run", leaseExpiresAt: new Date(Date.now() + 120_000) });
    await after.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, after.issueId));
    return runId;
  }
  async function restore(s: Session, from: Turn, currentRunId: string, storage = s.storage) {
    const backupRoot = join(environment.current.runtimeRoot, randomUUID()); homes.push(backupRoot);
    const found = await restoreDurableNativeHarnessBackup({ db: from.db, storage, companyId: from.companyId,
      scopeDigest: s.scopeDigest, backupRoot, currentRunId });
    return found ? await readFile(join(backupRoot, "current", "runner", "session.jsonl"), "utf8") : null;
  }
  const nextTurnReads = async (s: Session, from: Turn) => restore(s, from, await nextRun(from));
  const saves = async (s: Session, from: Turn) => (await from.db.select({ runId: nativeHarnessBackups.runId, status: nativeHarnessBackups.status })
    .from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, s.scopeDigest)).orderBy(asc(nativeHarnessBackups.createdAt)));
  const recoveries = async (from: Turn) => (await from.db.select({ runId: activityLog.runId }).from(activityLog)
    .where(and(eq(activityLog.action, "native_harness_backup_recovered"), eq(activityLog.runId, from.runId)))).length;

  async function savedThenInterrupted(cut = stopsAfterUpload, lifecycle?: string) {
    const s = session(), first = await turn(s, "turn 1");
    await first.save(); await first.finish();
    const second = await turn(s, "turn 1, turn 2", lifecycle);
    await expect(second.save(cut(s.storage))).rejects.toThrow("server stopped");
    return { s, first, second };
  }

  it("brings back the turn whose save was uploaded but not confirmed, with one download", async () => {
    const { s, first, second } = await savedThenInterrupted();
    await second.finish();
    let downloads = 0;
    const counted: StorageService = { ...s.storage, getObject: (...args) => { downloads++; return s.storage.getObject(...args); } };
    expect(await restore(s, second, await nextRun(second), counted)).toBe("turn 1, turn 2");
    expect(downloads).toBe(1);
    expect(await saves(s, second)).toEqual([{ runId: first.runId, status: "superseded" }, { runId: second.runId, status: "current" }]);
    expect(await recoveries(second)).toBe(1);
  });

  it("brings back a session whose only save was uploaded but not confirmed", async () => {
    const s = session(), only = await turn(s, "turn 1");
    await expect(only.save(stopsAfterUpload(s.storage))).rejects.toThrow("server stopped");
    await only.finish();
    expect(await nextTurnReads(s, only)).toBe("turn 1");
    expect(await saves(s, only)).toEqual([{ runId: only.runId, status: "current" }]);
  });

  it.each(["missing", "damaged"] as const)("keeps the save before it when the interrupted upload is %s", async state => {
    const { s, first, second } = await savedThenInterrupted(state === "missing" ? stopsBeforeUpload : stopsAfterUpload);
    await second.finish();
    if (state === "damaged") {
      const [row] = await second.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.scopeDigest, s.scopeDigest),
        eq(nativeHarnessBackups.runId, second.runId)));
      const objectKey = row!.reference.objectKey as string;
      await s.storage.deleteObject(second.companyId, objectKey);
      await s.storage.putFile({ companyId: second.companyId, namespace: "native-harness-backups", objectKey, originalFilename: null,
        contentType: "application/octet-stream", body: Buffer.from("cut short") });
    }
    expect(await nextTurnReads(s, second)).toBe("turn 1");
    expect(await saves(s, second)).toEqual([{ runId: first.runId, status: "current" }, { runId: second.runId, status: "pending" }]);
  });

  it("stops on a storage outage instead of going on with the save before it", async () => {
    const { s, first, second } = await savedThenInterrupted();
    await second.finish();
    const outage: StorageService = { ...s.storage, getObject: async () => { throw new Error("storage unavailable"); } };
    await expect(restore(s, second, await nextRun(second), outage)).rejects.toThrow("storage unavailable");
    expect(await saves(s, second)).toEqual([{ runId: first.runId, status: "current" }, { runId: second.runId, status: "pending" }]);
  });

  it.each<[string, (cut: Turn, s: Session) => Promise<unknown>]>([
    ["its result is not committed", t => t.db.update(nativeRunFinalizations).set({ phase: "observed" }).where(eq(nativeRunFinalizations.runId, t.runId))],
    ["a controller holds its run", t => t.db.update(nativeRunFinalizations).set({ leaseOwner: "finalizer" }).where(eq(nativeRunFinalizations.runId, t.runId))],
    ["another server took its run over", t => t.db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID() })
      .where(eq(nativeRunFinalizations.runId, t.runId))],
    ["its run was claimed again after the save", t => t.db.update(nativeRunFinalizations).set({ controllerGeneration: 2 })
      .where(eq(nativeRunFinalizations.runId, t.runId))],
    ["the session worked on after it", t => t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: t.runId,
      agentId: environment.current.agentId, seq: 1_000, eventType: "turn.started", createdAt: new Date(Date.now() + 1_000) })],
    ["an older release made it", (t, s) => t.db.update(nativeHarnessBackups).set({ reference: sql`${nativeHarnessBackups.reference} - 'runtimeOwner'` })
      .where(and(eq(nativeHarnessBackups.scopeDigest, s.scopeDigest), eq(nativeHarnessBackups.status, "pending")))],
  ])("leaves an interrupted save alone when %s", async (_reason, change) => {
    const cut = await savedThenInterrupted();
    await cut.second.finish();
    await change(cut.second, cut.s);
    expect(await nextTurnReads(cut.s, cut.second)).toBe("turn 1");
    expect(await saves(cut.s, cut.second)).toEqual([{ runId: cut.first.runId, status: "current" }, { runId: cut.second.runId, status: "pending" }]);
    expect(await recoveries(cut.second)).toBe(0);
  });

  it("leaves an interrupted save alone when its Runner had not stopped", async () => {
    const { s, first, second: cut } = await savedThenInterrupted(stopsAfterUpload, "ready");
    await cut.finish();
    expect(await nextTurnReads(s, cut)).toBe("turn 1");
    expect(await saves(s, cut)).toEqual([{ runId: first.runId, status: "current" }, { runId: cut.runId, status: "pending" }]);
  });

  it("lets only the run that has the task publish the save", async () => {
    const { s, first, second: cut } = await savedThenInterrupted();
    await cut.finish();
    const stale = await nextRun(cut);
    await nextRun(cut);
    expect(await restore(s, cut, stale)).toBe("turn 1");
    expect(await saves(s, cut)).toEqual([{ runId: first.runId, status: "current" }, { runId: cut.runId, status: "pending" }]);
  });

  it("never publishes a pre-copy that its own writer had to give up", async () => {
    const s = session(), only = await turn(s, "turn 1");
    await only.finish();
    const providerLeaseId = only.manifest.sourceProviderLeaseId;
    const stamp = createNativeHarnessBackupStamp({ manifestPath: join(only.root, "manifest.json"), sessionScopeId: s.scopeId,
      authorizedProviderLeaseId: providerLeaseId, normalizedSessionId: s.sessionId, runnerInstanceId: s.runnerInstanceId, completedAt: only.manifest.completedAt });
    await only.db.insert(environmentLeases).values({ companyId: only.companyId, issueId: only.issueId, heartbeatRunId: only.runId,
      providerLeaseId, status: "expired", metadata: { nativeHarnessBackup: stamp } });
    let next: string | undefined;
    const turnArrives: StorageService = { ...s.storage, putFile: input => s.storage.putFile(input), getObject: async (...args) => {
      next ??= await nextRun(only);
      return s.storage.getObject(...args);
    } };
    await expect(only.save(turnArrives, { providerLeaseId })).rejects.toThrow(/owner_lost|prestage_source_active/);
    expect(await restore(s, only, next!)).toBeNull();
    expect(await saves(s, only)).toEqual([{ runId: only.runId, status: "pending" }]);
  });

  it("lets a writer that was only slow finish after the same server's next run published its save", async () => {
    const s = session(), first = await turn(s, "turn 1");
    await first.save(); await first.finish();
    const slow = await turn(s, "turn 1, turn 2");
    await slow.finish();
    let read: string | null = null;
    await slow.save({ ...s.storage, putFile: input => s.storage.putFile(input), getObject: async (...args) => {
      read = await restore(s, slow, await nextRun(slow, environment.current.successor.bootId));
      return s.storage.getObject(...args);
    } });
    expect(read).toBe("turn 1, turn 2");
    expect(await saves(s, slow)).toEqual([{ runId: first.runId, status: "superseded" }, { runId: slow.runId, status: "current" }]);
  });
});
