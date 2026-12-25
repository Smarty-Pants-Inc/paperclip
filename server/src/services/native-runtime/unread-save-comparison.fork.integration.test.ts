// Fork: a person writes, the task's sandbox is gone, and so is its saved conversation. Watch what the server asks the store for before it gives the
// conversation up, what it leaves on disk, and what reaches its log and the person. Real Runner, queue, worker, PostgreSQL and S3 client. The provider of the sandbox and the model are stand-ins.
import { randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, readdir, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import pino from "pino";
import { beforeAll, expect, vi } from "vitest";
import { companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { logger } from "../../middleware/logger.js";
import { getStorageService } from "../../storage/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { LOST_SAVE } from "./unread-saved-conversation.fork.js";

describeEmbeddedPostgres("checking the store before giving up a saved conversation", () => {
  const fixture = nativeRestartFixture(), store = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let control: string;
  beforeAll(async () => {
    // Immutable directories survive the real archive round trip, including their modes.
    const { companyId, successor, runtimeRoot } = fixture.current;
    // The snapshot cache lives for the whole process, so keep the test's temporary root for the whole suite.
    vi.stubEnv("TMPDIR", await mkdtemp(join(runtimeRoot, "comparison-")));
    const { db, issueId, runId } = await fixture.seedRun(randomUUID());
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1,
      leaseOwner: "writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId });
    const root = await mkdtemp(join(runtimeRoot, "control-")), folder = join(root, "sessions");
    try {
      await mkdir(folder);
      await writeFile(join(folder, "history.json"), "[]");
      await chmod(folder, 0o500);
      await writeFile(join(root, "manifest.json"), JSON.stringify({ directories: ["sessions"] }));
      await persistNativeHarnessBackup({ db, storage: getStorageService(), owner, root, scopeDigest: randomBytes(32).toString("hex") });
      const [saved] = await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, runId));
      control = String(saved!.reference.objectKey);
    } finally { await removeNativeHarnessBackup(root); }
  });

  const looks = async (kind: "immutable directory" | "missing object" | "damaged object") => {
    const same = kind === "immutable directory", damaged = kind === "damaged object";
    const companyId = same ? fixture.current.companyId : randomUUID();
    if (!same) await createDb(fixture.current.temporary.connectionString).insert(companies).values({ id: companyId,
      name: "One conversation", issuePrefix: `ONE${companyId.slice(0, 6).toUpperCase()}` });
    const t = await refusingSandboxTask({ ...fixture, current: { ...fixture.current, companyId } });
    t.provider.reopenRecordedFolder = true;
    const coordinator = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true" ? null
      : createDeliveryWorkCoordinator({ owner: t.db, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; } });
    const signals = coordinator && deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    const output = logger as unknown as Record<symbol, unknown>, stream = pino.symbols.streamSym as unknown as symbol;
    const destination = output[stream], lines: string[] = [], methods: string[] = [];
    const scratch = tmpdir(), delay = LOST_SAVE.secondLookMs;
    const copies = async () => (await readdir(scratch)).filter(name => name.startsWith("pc-other-save-"));
    try {
      await signals?.ready();
      await t.db.update(nativeRunFinalizations).set({ updatedAt: new Date(Date.now() - 3_600_000) })
        .where(sql`${nativeRunFinalizations.failureDetail} ? 'savedConversationUnread'`);
      await t.say("Check March.", {}, (await t.otherServer()).wakeup);
      expect((await t.drain()).at(-1)?.status).toBe("succeeded");
      const current = async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current"))))[0];
      await expect.poll(current, { timeout: 20_000 }).toBeDefined();
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      await expect.poll(async () => (await runtime.destroyReusableSandboxLeases({ companyId, issueId: t.issueId })).length, { timeout: 20_000 }).toBe(1);
      for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }
      const save = (await current())!, storage = getStorageService();
      if (damaged) await t.db.update(nativeHarnessBackups).set({ reference: { ...save.reference, sha256: "0".repeat(64) } }).where(eq(nativeHarnessBackups.id, save.id));
      else await storage.deleteObject(companyId, String(save.reference.objectKey));
      store.refuse = (method, path) => {
        if (path.includes(control)) methods.push(method);
        return !same && method === "GET" && path.includes("native-harness-backups") && !path.includes(companyId) ? 403 : false;
      };
      LOST_SAVE.secondLookMs = 0;
      output[stream] = { write: (line: string) => lines.push(line) };
      await sandboxBoard(t.db, t.pluginWorkerManager, t).comment("Check April too.", true);
      await expect.poll(async () => (await t.drain()).at(-1)?.status, { timeout: 30_000 }).toBe("scheduled_retry");
      const retry = (await t.runs()).at(-1)!;
      expect(retry.scheduledRetryReason, JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.error]))).toBe("storage_unavailable_wait");
      await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
      await expect.poll(async () => (await t.drain()).find(row => row.id === retry.id)?.status, { timeout: 30_000 }).toBe("failed");
      const [decision] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, retry.id));
      expect.soft(methods).toEqual(same ? ["GET"] : []);
      expect.soft(await copies()).toEqual([]);
      expect.soft(decision?.failureDetail).toMatchObject({ savedConversationUnread: same ? "lost" : "gone" });
      if (!same) expect((await t.runs()).at(-1)).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "storage_unavailable_wait" });
      const diagnostics = lines.map(line => JSON.parse(line)).filter(line => line.runId === retry.id && /saved conversation.*missing or damaged/.test(line.msg));
      expect(diagnostics).toHaveLength(1);
      expect(diagnostics[0]).not.toHaveProperty("err");
      expect(diagnostics[0].errorClass).toEqual(expect.any(String));
      // The storage's own words can name its address and its keys. Neither the person nor the log gets them.
      const expectOwnWords = async () => {
        const read = JSON.stringify([(await t.runs()).map(run => run.error), await t.db.select({ body: issueComments.body, metadata: issueComments.metadata }).from(issueComments).where(eq(issueComments.issueId, t.issueId)),
          (await t.holds()).map(hold => hold.nextAction), (await t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents)
            .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId)).where(eq(heartbeatRuns.agentId, t.agentId))).map(event => event.message)]);
        for (const own of ["Object not found", "native_harness_storage_hash_mismatch", String(save.reference.objectKey), control]) {
          expect.soft(read.includes(own), `the person reads: ${own}`).toBe(false);
          expect.soft(lines.filter(line => line.includes(own)).map(line => line.slice(0, 600)), `the log has: ${own}`).toEqual([]);
        }
      };
      await expectOwnWords();
    } finally {
      output[stream] = destination;
      LOST_SAVE.secondLookMs = delay;
      delete store.refuse;
      for (const run of await t.runs()) if (run.status === "scheduled_retry") await t.heartbeat.cancelRun(run.id, "Case over", { expectedStatus: "scheduled_retry" });
      // The cases share one database and one model. No server of the next one may take this task up.
      await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
      await t.heartbeat.drainActiveRunExecutions();
      await t.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.issueId, t.issueId));
      await signals?.stop();
      await coordinator?.stop();
      await t.close();
      for (const copy of await copies()) await removeNativeHarnessBackup(join(scratch, copy));
    }
  };

  boxIt.each(["immutable directory", "missing object", "damaged object"] as const)("second look: %s", kind => looks(kind), 180_000);
});
