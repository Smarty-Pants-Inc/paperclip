// Fork: a finished turn is saved, its sandbox does not wake, and nothing opens the saved conversation any more. Another conversation's save
// opens, so the storage is sound: after a second look, a minute later, the task goes on by itself in a new conversation, and says so
// (unread-saved-conversation.fork.ts). It goes on in the task's own folder with its saved files, whether the person writes or presses Retry.
// Opens the save again before that second look, the old conversation goes on. Real queue, worker, HTTP route, PostgreSQL, object store,
// executor and Runner; only the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { randomBytes, randomUUID } from "node:crypto";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { asc, eq, ne } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { agents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { getStorageService } from "../../storage/index.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { SAVED_CONVERSATION_LOST_REASON } from "./unread-saved-conversation.fork.js";

const WORDS = "Check April too.", MORE = "And May, please.";
/** What the person is told, and the reason that the page shows beside it. */
const NEW = { body: "New session · Earlier messages are still available.", reason: SAVED_CONVERSATION_LOST_REASON };
/** The same after Retry on the page of a failed run. */
const NEW_AFTER_RUN_RETRY = { ...NEW, reason: "the saved conversation could not be continued" };
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Run = Awaited<ReturnType<Task["runs"]>>[number];

describeEmbeddedPostgres("Retry when nothing opens the saved conversation", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, alone: undefined | (() => Promise<void>);
  // Another conversation of the company, whose save opens. Without one nobody can tell a lost save from a fault of the whole store,
  // and then every start waits for the store (unread-saved-conversation.fork.ts).
  beforeAll(async () => {
    const { companyId, successor, runtimeRoot } = fixture.current, { db, issueId, runId } = await fixture.seedRun(randomUUID());
    await db.update(nativeRunFinalizations).set({ controllerBootId: successor.bootId, controllerGeneration: 1, leaseOwner: "writer", leaseExpiresAt: new Date(Date.now() + 120_000) }).where(eq(nativeRunFinalizations.runId, runId));
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId: successor.bootId }), root = await mkdtemp(join(runtimeRoot, "control-"));
    try {
      await mkdir(join(root, "sessions")); await writeFile(join(root, "sessions", "history.json"), "[]");
      await writeFile(join(root, "manifest.json"), JSON.stringify({ directories: ["sessions"] }));
      await persistNativeHarnessBackup({ db, storage: getStorageService(), owner, root, scopeDigest: randomBytes(32).toString("hex") });
    } finally { await removeNativeHarnessBackup(root); }
    // That turn is over. A run that still stands as running would hold the test's clock.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
  });
  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); // Only shareWork, below, makes this process such a server.
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    t.provider.reopenRecordedFolder = true;
    await t.worksInFolder();
    // This server shares its work with others, as in production.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
  });
  afterEach(async () => { await alone?.(); alone = undefined; await t?.close(); });
  /** No run is left to do. Servers that share their work start one a moment after it was asked for. */
  const ended = () => expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);

  const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace).workspaceId;
  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} fresh=${run.contextSnapshot?.forceFreshSession} ${run.error ?? ""}`).join("\n");
  const notices = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt)))
    .filter(comment => comment.body.startsWith("New session")).map(comment => ({ body: comment.body,
      reason: (comment.metadata?.sections ?? []).flatMap(section => section.rows).flatMap(row => row.type === "key_value" && row.label === "Reason" ? [row.value] : [])[0] }));

  /** One finished turn, its files and its conversation saved and its sandbox asleep. From now on that does not wake, and no copy of the
   * conversation opens, in the store or on this server. The returned function puts the copies back. */
  async function unopened(how: "damaged" | "gone", wakes: "expired" | "refused") {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const saves = () => t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    await expect.poll(async () => (await saves()).map(row => row.status), { timeout: 60_000 }).toContain("current");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const back: Array<() => unknown> = [];
    for (const { reference } of await saves()) {
      const object = `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/${process.env.PAPERCLIP_STORAGE_S3_BUCKET}/${(reference as { objectKey: string }).objectKey}`;
      const bytes = new Uint8Array(await (await fetch(object)).arrayBuffer());
      back.push(() => fetch(object, { method: "PUT", body: bytes }));
      expect((await fetch(object, how === "damaged" ? { method: "PUT", body: "damaged" } : { method: "DELETE" })).ok).toBe(true);
    }
    for (const name of readdirSync(t.controller, { recursive: true }).map(String)) if (name.includes("failover-backups") && name.endsWith("runner-state.json")) {
      const path = join(t.controller, name), text = readFileSync(path);
      back.push(() => writeFileSync(path, text));
      writeFileSync(path, "{}");
    }
    t.provider.resume = () => wakes;
    // Not for minutes here.
    Object.assign(onlyCopyWait, { ms: 10_000, everyMs: 5_000 });
    return { first: first!, putBack: async () => { for (const one of back) await one(); } };
  }

  async function press() {
    const observed = (await t.runs()).at(-1)!, app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: observed.id, idempotencyKey: randomUUID() });
    expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
  }
  /** Retry on the page of the failed run. */
  const pressOnRun = async () => {
    const failed = (await t.runs()).findLast(run => run.status === "failed")!; // The next start is planned already.
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run", failedRunId: failed.id,
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, triggeredBy: "board", actorId: t.owner } } as never);
  };

  /** The server's own work for a while. Nobody presses. */
  async function meanwhile(words = WORDS) {
    await ended();
    for (let n = 0; n < 4 && !await t.heard(words); n++) {
      await advanceStoredTime(t.db, 5 * 60_000, { betweenStarts: true });
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await ended();
    }
  }
  /** The first look: the start has failed, nothing is answered, and nobody is told of a new conversation. */
  async function expectFirstLookOnly() {
    await expect.poll(async () => { await t.drain(); return (await t.runs()).map(run => run.errorCode).filter(Boolean); }, { timeout: 60_000 }).toEqual(["storage_unavailable"]);
    expect(await t.heard(WORDS), await seen()).toBe(0);
    expect(await notices(), "nobody is told of a new conversation before it begins").toEqual([]);
  }
  const ledger = () => [...t.boxes.values()].flatMap(box => readdirSync(box.outside("/box"), { recursive: true }).map(String)
    .filter(name => name.endsWith("ledger.txt")).map(name => readFileSync(join(box.outside("/box"), name), "utf8")));

  /** Answered once, in a new conversation, in the task's own folder with its saved file, and the person is told. Then that one goes on. */
  async function expectNewConversation(first: Run, oldBox: string, told = NEW) {
    const last = (await t.runs()).at(-1)!;
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect(last.status, await seen()).toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(folder(last), "the task's own folder").toBe(folder(first));
    // Each start that only looked had a sandbox of its own, with the saved file and nothing more in it.
    const files = ledger();
    expect(files.at(-1), "the saved file is there, and this turn wrote on").toBe("turn 1\nturn 1\n");
    expect(new Set(files.slice(0, -1)), "no other start did any work").toEqual(new Set(["turn 1\n"]));
    expect(t.boxes.has(oldBox), "the old sandbox is kept").toBe(true);
    expect(await notices(), "the person is told that a new conversation began, and why").toEqual([told]);
    await t.say(MORE);
    await meanwhile(MORE);
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: last.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "the new conversation knows its own turn").toEqual([0, 0, 1]);
    expect(await notices()).toEqual([told]);
  }

  boxIt.each([["damaged", "expired"], ["gone", "expired"], ["damaged", "refused"]] as const)("goes on by itself in a new conversation with the saved files (the save is %s, the sandbox answers its wake with %s)", async (how, wakes) => {
    const { first } = await unopened(how, wakes), [box] = [...t.boxes.keys()];
    await t.say(WORDS);
    await expectFirstLookOnly();
    await meanwhile();
    await expectNewConversation(first, box!);
  }, 300_000);

  // A person who doesn't wait for the second look presses Retry. That is no second answer and no second notice.
  boxIt.each([["the task", press, NEW], ["the failed run", pressOnRun, NEW_AFTER_RUN_RETRY]] as const)("answers once when Retry is pressed before the second look, on %s", async (_where, retry, told) => {
    const { first } = await unopened("damaged", "expired"), [box] = [...t.boxes.keys()];
    await t.say(WORDS);
    await expectFirstLookOnly();
    await retry();
    await meanwhile();
    await expectNewConversation(first, box!, told);
  }, 300_000);

  boxIt("goes on in the saved conversation when its save opens again before the second look", async () => {
    const { first, putBack } = await unopened("damaged", "expired");
    await t.say(WORDS);
    await expectFirstLookOnly();
    await putBack();
    await meanwhile();
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "it knows the turn before").toEqual([0, 1]);
    expect(await notices()).toEqual([]);
  }, 300_000);

  boxIt("stays in the new conversation when the old save opens again later", async () => {
    const { first, putBack } = await unopened("damaged", "expired"), [box] = [...t.boxes.keys()];
    await t.say(WORDS);
    await expectFirstLookOnly();
    await meanwhile();
    await putBack();
    await expectNewConversation(first, box!);
  }, 300_000);
});
