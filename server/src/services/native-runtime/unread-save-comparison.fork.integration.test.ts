// Fork: a person writes, the task's sandbox is gone, and so is its saved conversation. Watch what the server asks the store for before it gives the
// conversation up, what it leaves on disk, what reaches its log and the person, and that a company with nothing to compare with is answered at the
// last try. Real Runner, queue, worker, PostgreSQL and S3 client. The provider of the sandbox and the model are stand-ins.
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
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { logger } from "../../middleware/logger.js";
import { getStorageService } from "../../storage/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { LOST_SAVE, MOST_TRIES } from "./unread-saved-conversation.fork.js";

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

  const looks = async (kind: "immutable directory" | "missing object" | "damaged object" | "unreadable neighbour" | "younger neighbour" | "dead neighbour", last?: "its own last try" | "a message after the last try" | "a message after the start that gave it up") => {
    const same = kind === "immutable directory", neighbour = kind === "unreadable neighbour", damaged = kind === "damaged object", younger = kind === "younger neighbour", dead = kind === "dead neighbour";
    const companyId = same || neighbour || younger || dead ? fixture.current.companyId : randomUUID();
    if (!same && !neighbour && !younger && !dead) await createDb(fixture.current.temporary.connectionString).insert(companies).values({ id: companyId,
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
      const age = (createdAt: Date) => t.db.update(nativeHarnessBackups).set({ createdAt }).where(sql`${nativeHarnessBackups.reference}->>'objectKey' = ${control}`);
      if (younger) await age(new Date(Date.now() + 1_000));
      store.refuse = (method, path) => {
        if (path.includes(control)) methods.push(method);
        if (neighbour) return method === "GET" && path.includes("native-harness-backups") && !path.includes(String(save.reference.objectKey)) ? 403 : false;
        // The file of the older save is gone as well.
        if (dead) return method === "GET" && path.includes(control) ? 404 : false;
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
      if (neighbour || dead) expect.soft(methods.length, "the other save was asked for").toBeGreaterThan(0);
      else expect.soft(methods).toEqual(same ? ["GET"] : []);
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
      if (younger) await age(new Date(save.createdAt.getTime() - 3_600_000));
      if (!last) return;
      const waiting = (await t.runs()).at(-1)!;
      if (last === "its own last try") {
        // The day of waiting is put forward: the next start is the last one that comes by itself.
        await t.db.update(heartbeatRuns).set({ scheduledRetryAttempt: MOST_TRIES }).where(eq(heartbeatRuns.id, waiting.id));
        await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
      } else if (last === "a message after the start that gave it up") {
        // As the server leaves the start that gave the conversation up, when nothing has followed it yet.
        await t.db.update(nativeRunFinalizations).set({ failureDetail: { savedConversationUnread: "lost" } }).where(eq(nativeRunFinalizations.runId, retry.id));
        await sandboxBoard(t.db, t.pluginWorkerManager, t).comment("Are you there?", true);
      } else {
        // The starts of that day, written as the server leaves them. Then the person writes once more, which begins a count of its own.
        const failed = (await t.runs()).find(run => run.id === retry.id)!, [ended] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, failed.id));
        for (let n = 1; n < MOST_TRIES; n++) {
          const id = randomUUID(), own = <T>(row: T): T => JSON.parse(JSON.stringify(row).replaceAll(failed.id, id)) as T, at = new Date(failed.createdAt.getTime() + n);
          await t.db.insert(heartbeatRuns).values({ ...failed, id, wakeupRequestId: null, createdAt: at, runnerProfileJson: own(failed.runnerProfileJson), resultJson: own(failed.resultJson) });
          await t.db.insert(nativeRunFinalizations).values({ ...ended!, runId: id, createdAt: at });
        }
        await sandboxBoard(t.db, t.pluginWorkerManager, t).comment("Are you there?", true);
      }
      const over = async () => neighbour ? (await t.holds()).some(hold => hold.status === "active") : (await t.runs()).at(-1)!.status === "succeeded" && await t.heard("Check April too.") > 0;
      await t.drain();
      if (!await over()) await serverWorksUntil(t, over, 120_000);
      const seen = JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.error, run.scheduledRetryReason]));
      const marks = (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, t.issueId))).map(row => row.failureDetail?.savedConversationUnread);
      const notices = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).map(row => row.body).filter(body => body.startsWith("New session"));
      const answer = { lost: marks.filter(mark => mark === "lost").length, heard: await t.heard("Check April too."), opens: (await t.opens()).map(open => open.event), notices: notices.length };
      if (neighbour) {
        // There is a save to compare with, and it doesn't open. That is a storage to look after, and a person is asked.
        expect(answer, seen).toEqual({ lost: 0, heard: 0, opens: ["start"], notices: 0 });
        expect((await t.holds()).find(hold => hold.status === "active")?.nextAction).toContain("could not be read in 36 tries");
      } else {
        // Nothing in the company can be compared with, not now and not later: there is no other save, or it is gone as well. The person is answered, and told that the conversation is new.
        expect(answer, seen).toEqual({ lost: last === "a message after the start that gave it up" ? 2 : 1, heard: 1, opens: ["start", "start"], notices: 1 });
        await t.drain();
        expect(await t.heard("Check April too."), "once").toBe(1);
      }
      await expectOwnWords();
      // Nothing is deleted: the save is still written down, and so are the bytes that were there.
      const [kept] = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.id, save.id));
      expect(kept?.reference).toMatchObject({ objectKey: save.reference.objectKey });
      if (damaged) expect((await storage.headObject(companyId, String(save.reference.objectKey))).exists, "the damaged copy").toBe(true);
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
  // A wrong storage that can be written gives out whatever was saved since. That says nothing about a save from before.
  boxIt("second look: the only other save is younger than the lost one", () => looks("younger neighbour"), 180_000);
  boxIt.each(["missing object", "damaged object"] as const)("last try in a company without another save: %s", kind => looks(kind, "its own last try"), 300_000);
  boxIt.each(["missing object", "damaged object"] as const)("a message after the last try in a company without another save: %s", kind => looks(kind, "a message after the last try"), 300_000);
  boxIt("a message after the start that gave the conversation up", () => looks("missing object", "a message after the start that gave it up"), 300_000);
  boxIt("last try beside another save that is gone as well", () => looks("dead neighbour", "its own last try"), 300_000);
  boxIt("last try beside another save that is refused", () => looks("unreadable neighbour", "its own last try"), 300_000);
});
