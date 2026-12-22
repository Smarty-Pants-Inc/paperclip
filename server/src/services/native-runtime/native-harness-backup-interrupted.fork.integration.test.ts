// Fork suite: a server that stops between a session save's upload and its publication leaves the whole object behind a
// `pending` row. The session's next restore must bring back that turn, not the one before it. Real Postgres, a real
// object store on disk and real session files; every case goes through the save and the restore a run uses.
import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, it } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup, restoreDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";

describeEmbeddedPostgres("a session save interrupted before it was confirmed", () => {
  const environment = nativeRestartFixture();
  const masterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  const homes: string[] = [];
  beforeEach(() => { process.env.PAPERCLIP_SECRETS_MASTER_KEY = "51".repeat(32); });
  afterEach(async () => {
    if (masterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY = masterKey;
    for (const home of homes.splice(0)) await removeNativeHarnessBackup(home);
  });

  function session() {
    const storage = createStorageService(createLocalDiskStorageProvider(join(environment.current.runtimeRoot, "durable-objects")));
    return { storage, sessionId: randomUUID(), scopeDigest: createHash("sha256").update(randomUUID()).digest("hex") };
  }
  type Session = ReturnType<typeof session>;

  /** One turn of the session: its run, and its session files ready to be saved. */
  async function turn(s: Session, text: string) {
    const { companyId, runtimeRoot, successor } = environment.current;
    const { db, runId, issueId } = await environment.seedRun(randomUUID());
    await db.update(heartbeatRuns).set({ nativeSessionId: s.sessionId }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner: "session-writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const home = join(runtimeRoot, randomUUID()), root = join(home, "current"); homes.push(home);
    await mkdir(join(root, "runner"), { recursive: true });
    await writeFile(join(root, "runner", "runner-state.json"), JSON.stringify({ runId, lifecycle: "suspended" }));
    await writeFile(join(root, "runner", "session.jsonl"), text);
    await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", runId, text }));
    const owner = () => nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const save = async (storage: StorageService = s.storage) =>
      persistNativeHarnessBackup({ db, storage, owner: await owner(), scopeDigest: s.scopeDigest, root });
    const finish = async () => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: run!.completionContractId!,
        serverFingerprint: runId, schemaStatus: "accepted", resultJson: { summary: text }, canonicalSha256: runId }).returning();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(nativeRunFinalizations).set({ phase: "committed", resultId: result!.id, leaseOwner: null, leaseExpiresAt: null })
        .where(eq(nativeRunFinalizations.runId, runId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    };
    return { db, companyId, runId, save, finish };
  }
  type Turn = Awaited<ReturnType<typeof turn>>;

  /** The store as the server left it: the upload is answered, and the server is gone before the check reads a byte. */
  const stopsAfterUpload = (storage: StorageService): StorageService => ({ ...storage, putFile: input => storage.putFile(input),
    getObject: async () => { throw new Error("server stopped"); } });
  const stopsBeforeUpload = (storage: StorageService): StorageService => ({ ...storage,
    putFile: async () => { throw new Error("server stopped"); } });

  async function nextTurnReads(s: Session, from: Turn) {
    const backupRoot = join(environment.current.runtimeRoot, randomUUID()); homes.push(backupRoot);
    const found = await restoreDurableNativeHarnessBackup({ db: from.db, storage: s.storage, companyId: from.companyId,
      scopeDigest: s.scopeDigest, backupRoot });
    return found ? await readFile(join(backupRoot, "current", "runner", "session.jsonl"), "utf8") : null;
  }
  const saves = async (s: Session, from: Turn) => (await from.db.select({ runId: nativeHarnessBackups.runId, status: nativeHarnessBackups.status })
    .from(nativeHarnessBackups).where(eq(nativeHarnessBackups.scopeDigest, s.scopeDigest)).orderBy(asc(nativeHarnessBackups.createdAt)));

  async function savedThenInterrupted(cut: (storage: StorageService) => StorageService) {
    const s = session(), first = await turn(s, "turn 1");
    await first.save(); await first.finish();
    const second = await turn(s, "turn 1, turn 2");
    await expect(second.save(cut(s.storage))).rejects.toThrow("server stopped");
    return { s, first, second };
  }

  it("brings back the turn whose save was uploaded but not confirmed", async () => {
    const { s, first, second } = await savedThenInterrupted(stopsAfterUpload);
    await second.finish();
    expect(await nextTurnReads(s, second)).toBe("turn 1, turn 2");
    expect(await saves(s, second)).toEqual([{ runId: first.runId, status: "superseded" }, { runId: second.runId, status: "current" }]);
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

  it.each(["its run is still held", "its result is not committed", "the session worked on after it"])(
    "leaves an interrupted save alone when %s", async reason => {
      const { s, first, second } = await savedThenInterrupted(stopsAfterUpload);
      if (reason !== "its run is still held") await second.finish();
      if (reason === "its result is not committed") {
        await second.db.update(nativeRunFinalizations).set({ phase: "observed" }).where(eq(nativeRunFinalizations.runId, second.runId));
      }
      if (reason === "the session worked on after it") {
        await second.db.insert(heartbeatRunEvents).values({ companyId: second.companyId, runId: second.runId,
          agentId: environment.current.agentId, seq: 1_000, eventType: "turn.started", createdAt: new Date(Date.now() + 1_000) });
      }
      expect(await nextTurnReads(s, second)).toBe("turn 1");
      expect(await saves(s, second)).toEqual([{ runId: first.runId, status: "current" }, { runId: second.runId, status: "pending" }]);
    });

  it("lets a writer that was only slow finish after the next run published its save", async () => {
    const s = session(), first = await turn(s, "turn 1");
    await first.save(); await first.finish();
    const second = await turn(s, "turn 1, turn 2");
    await second.finish();
    let read: string | null = null;
    await second.save({ ...s.storage, putFile: input => s.storage.putFile(input), getObject: async (...args) => {
      read = await nextTurnReads(s, second);
      return s.storage.getObject(...args);
    } });
    expect(read).toBe("turn 1, turn 2");
    expect(await saves(s, second)).toEqual([{ runId: first.runId, status: "superseded" }, { runId: second.runId, status: "current" }]);
  });
});
