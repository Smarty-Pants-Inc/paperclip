// Fork: a finished turn is saved, its sandbox does not wake, and nothing opens the saved conversation any more. Another conversation's save
// opens, so the storage is sound: after a second look, a minute later, the task goes on by itself in a new conversation, and says so
// (unread-saved-conversation.fork.ts). It goes on in the task's own folder with its saved files, whether the person writes or presses Retry.
// Opens the save again before that second look, the old conversation goes on. Real queue, worker, HTTP route, PostgreSQL, object store,
// executor and Runner; only the provider (at its plug-in's RPC edge) and the model are stand-ins.
// And the other way round: the store lacks the last turn, but this server still holds the whole conversation. Then a person's Retry goes on in it
// at the first press, once the provider sees the old sandbox destroyed (last-turn-held-here.fork.ts).
import { randomBytes, randomUUID } from "node:crypto";
import { execFileSync } from "node:child_process";
import { readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { cp, mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { asc, desc, eq, ne } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { agents, environmentLeases, environments, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, projects, projectWorkspaces } from "@paperclipai/db";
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
import { prepareUnconfirmedSourceSandboxStop } from "../sandbox-stop-and-retain.js";
import { getStorageService } from "../../storage/index.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { closeWarmNativeSessionsForEnvironment, warmRetirementSaveWait } from "./native-session-executor.js";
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
  const store = objectStorage(fixture);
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
  const saveWait = { ...warmRetirementSaveWait };
  afterEach(async () => { store.refuse = undefined; Object.assign(warmRetirementSaveWait, saveWait); await alone?.(); alone = undefined; await t?.close(); });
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

  const SECOND = "Check the second page.";
  const refuseSaves = () => { store.refuse = (method, path) => ["PUT", "POST"].includes(method) && path.includes("native-harness-backups") && 403; };
  /** Where this server keeps its own copy of a conversation after each turn, and the run whose turn is the last one in it. */
  const copies = () => readdirSync(t.controller, { recursive: true }).map(String).filter(name => name.endsWith("failover-backups/warm/current/runner/runner-state.json"))
    .map(name => ({ root: join(t.controller, name, "../.."), runId: (JSON.parse(readFileSync(join(t.controller, name), "utf8")) as { runId: string }).runId }));
  const lastLease = async (issueId = t.issueId) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, issueId)).orderBy(desc(environmentLeases.createdAt)).limit(1))[0]!;
  /** Its save is refused too, so it stays open on this server. */
  const closeSession = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });

  /** Two answered turns. The store has the first one and refuses the second, which only this server holds, beside the sandbox. */
  async function secondTurnOnlyHere() {
    // Not for a minute here.
    Object.assign(warmRetirementSaveWait, { limitMs: 5_000 });
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    await closeSession();
    refuseSaves();
    await t.say(SECOND);
    await ended();
    const second = (await t.runs()).at(-1)!;
    expect(second.status, second.error ?? "second turn").toBe("succeeded");
    await expect.poll(() => copies().map(copy => copy.runId), { timeout: 60_000 }).toEqual([second.id]);
    return { first: first!, second };
  }
  /** Her message comes while no sandbox can be had, so its start falls. */
  async function fallenStart() {
    const available = (status: "active" | "archived") => t.db.update(environments).set({ status }).where(eq(environments.id, t.environmentId));
    await available("archived");
    await t.say(WORDS);
    await ended();
    await available("active");
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "failed", errorCode: "setup_failed" });
    expect(await t.heard(WORDS)).toBe(0);
  }
  /** The provider has it no more. */
  async function loseSandbox() {
    for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
  }
  /** What a start leaves behind that waited in vain for the save of the turn before: the mark on the sandbox's entry, whose time is over. */
  async function markUnsaved(lease: typeof environmentLeases.$inferSelect) {
    await t.db.update(environmentLeases).set({ status: "retained", metadata: { ...lease.metadata, replaceBeforeReuse: { schema: "paperclip.replace-before-reuse.v1",
      runId: lease.heartbeatRunId, predecessorRunId: lease.heartbeatRunId, recordedAt: new Date(Date.now() - 700_000).toISOString() } } }).where(eq(environmentLeases.id, lease.id));
  }
  /** The server's recovery of that turn has given up, without a result. */
  async function recoveryGaveUp(runId: string, failureCode: string) {
    await t.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode, resultId: null, decisionId: null, assessmentId: null, leaseOwner: null,
      failureDetail: { systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, sourceRunId: runId, revision: 1, generationId: randomUUID(), intentId: null, phase: "verify_execution",
        state: "exhausted", attemptId: null, attempts: 1, retriesUsed: 0, firstFailureAt: null, nextAttemptAt: null, deadlineAt: null, providerCooldownAt: null, failure: null,
        preservationOperationIds: [], freshAttemptRunId: null } } }).where(eq(nativeRunFinalizations.runId, runId));
  }
  const said = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => /^New session|goes on without its answer/.test(comment.body)).map(comment => comment.body);

  /** She presses, and the next start answers: in the old conversation with both its turns, in the same folder with every line, and nobody is told of a loss. */
  async function expectAnswerInOldConversation(first: Run, retry: () => Promise<unknown> = press) {
    const before = (await t.runs()).length;
    await retry();
    await new Promise(resolve => setTimeout(resolve, 500));
    await ended();
    const runs = await t.runs(), last = runs.at(-1)!;
    expect(runs.length, await seen()).toBe(before + 1);
    expect(last, await seen()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(folder(last), "the task's own folder").toBe(folder(first));
    const [opened] = await t.opens(), turn = (await t.turns()).at(-1)!;
    expect(turn, "it knows both turns before").toMatchObject({ thread: opened!.thread, before: 2 });
    expect(await t.heard(WORDS)).toBe(1);
    expect(await said()).toEqual([]);
    return last;
  }

  boxIt.each([["the task", "closed", press], ["the task", "still open", press], ["the failed run", "closed", pressOnRun]] as const)(
    "goes on in the old conversation when only this server has its last turn: Retry on %s, its session was %s", async (_where, session, retry) => {
      const { first } = await secondTurnOnlyHere();
      if (session === "closed") await closeSession();
      await fallenStart();
      await loseSandbox();
      await expectAnswerInOldConversation(first, retry);
      expect(ledger()).toEqual(["turn 1\nturn 2\nturn 3\n"]);
      const entries = await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId));
      expect(entries.filter(entry => entry.status === "retained").map(entry => entry.providerLeaseId), "only the new sandbox's entry is open").toEqual([...t.boxes.keys()]);
    }, 300_000);

  boxIt.each(["native_retry_cancelled", "native_restart_recovery_blocked"])("goes on in it when the server's recovery of that turn gave up as well: %s", async code => {
    const { first, second } = await secondTurnOnlyHere();
    await closeSession();
    await markUnsaved(await lastLease());
    await fallenStart();
    await recoveryGaveUp(second.id, code);
    await loseSandbox();
    await expectAnswerInOldConversation(first);
    expect(ledger()).toEqual(["turn 1\nturn 2\nturn 3\n"]);
  }, 300_000);

  boxIt("goes on in it when the sandbox refused its wake at the first press and is gone at the next one", async () => {
    const { first, second } = await secondTurnOnlyHere();
    await closeSession();
    await markUnsaved(await lastLease());
    await fallenStart();
    await recoveryGaveUp(second.id, "native_restart_recovery_blocked");
    t.provider.resume = () => "refused";
    await press();
    await ended();
    expect((await t.runs()).at(-1), "the server has planned the next try itself").toMatchObject({ status: "scheduled_retry" });
    expect((await t.runs()).at(-2), await seen()).toMatchObject({ status: "failed", errorCode: "reusable_sandbox_resume_failed" });
    t.provider.resume = undefined;
    await loseSandbox();
    // Her press joins that planned start.
    await press();
    await new Promise(resolve => setTimeout(resolve, 500));
    await ended();
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(await said()).toEqual([]);
  }, 300_000);

  boxIt("goes on in it when an earlier Retry had ordered the stop of that sandbox, and its provider then has it no more", async () => {
    const { first, second } = await secondTurnOnlyHere();
    await closeSession();
    await markUnsaved(await lastLease());
    await fallenStart();
    await recoveryGaveUp(second.id, "native_restart_recovery_blocked");
    await prepareUnconfirmedSourceSandboxStop(t.db, await lastLease(), { stoppedByRetry: { runId: randomUUID() } });
    await loseSandbox();
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    expect((await lastLease()).metadata?.remoteExecutionTermination, "the stop found it gone").toMatchObject({ state: "destroyed" });
    await expectAnswerInOldConversation(first);
    expect(ledger()).toEqual(["turn 1\nturn 2\nturn 3\n"]);
  }, 300_000);

  boxIt("goes on in it when a start in between waited for that save and fell", async () => {
    const { first } = await secondTurnOnlyHere();
    await closeSession();
    await t.say(WORDS);
    await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.runs()).filter(run => run.status === "failed").map(run => run.errorCode); }, { timeout: 120_000 })
      .toEqual(["native_predecessor_retirement_unproven"]);
    // The server's own next start falls too, before it has a sandbox. By then the entry of the sandbox is let go.
    await t.db.update(environments).set({ status: "archived" }).where(eq(environments.id, t.environmentId));
    await expect.poll(async () => {
      await advanceStoredTime(t.db, 3 * 60_000, { betweenStarts: true });
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.heartbeat.resumeQueuedRuns();
      return [(await t.runs()).map(run => run.status), (await lastLease()).status];
    }, { timeout: 120_000, interval: 2_000 }).toEqual([["succeeded", "succeeded", "failed", "failed"], "released"]);
    await t.db.update(environments).set({ status: "active" }).where(eq(environments.id, t.environmentId));
    expect((await lastLease()).metadata?.replaceBeforeReuse, "the start that waited left its mark").toBeTruthy();
    await loseSandbox();
    await expectAnswerInOldConversation(first);
    expect(ledger()).toEqual(["turn 1\nturn 2\nturn 3\n"]);
  }, 400_000);

  boxIt("goes on in it when the store does not answer either", async () => {
    const { first } = await secondTurnOnlyHere();
    await closeSession();
    await fallenStart();
    await loseSandbox();
    store.refuse = (_method, path) => path.includes("native-harness-backups") && 403;
    await expectAnswerInOldConversation(first);
  }, 300_000);

  // The provider calls the old sandbox expired, and does not say that it is gone.
  const sandboxOutOfReach = () => {
    const [old] = [...t.boxes.keys()];
    t.provider.resume = id => id === old ? "expired" : undefined;
    t.provider.inspect = () => "unknown";
    return old!;
  };

  // The store has every turn, and only gives none out at the moment. That is no "no".
  boxIt.each(["has a copy too", "has no copy"])("goes on in the saved conversation when the store does not give it out while she presses, and this server %s", async copy => {
    const [first] = await t.wake();
    await t.say(SECOND);
    await ended();
    expect((await t.runs()).map(run => run.status), await seen()).toEqual(["succeeded", "succeeded"]);
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current").map(row => row.runId),
      { timeout: 60_000 }).toEqual([(await t.runs()).at(-1)!.id]);
    await closeSession();
    await fallenStart();
    if (copy === "has no copy") for (const session of readdirSync(t.controller)) rmSync(join(t.controller, session, "failover-backups"), { recursive: true, force: true });
    const old = sandboxOutOfReach();
    store.refuse = (_method, path) => path.includes("native-harness-backups") && 403;
    await press();
    await new Promise(resolve => setTimeout(resolve, 500));
    await ended();
    store.refuse = undefined;
    // Without a copy that start has waited for the store, and the server's own next one goes on.
    if (copy === "has no copy") expect(await t.heard(WORDS), await seen()).toBe(0);
    await meanwhile();
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    expect(folder((await t.runs()).at(-1)!), "the task's own folder").toBe(folder(first!));
    expect((await t.turns()).map(turn => turn.before), "it knows both turns before").toEqual([0, 1, 2]);
    expect(await t.heard(WORDS)).toBe(1);
    expect(ledger().at(-1)).toBe("turn 1\nturn 2\nturn 3\n");
    expect(await said()).toEqual([]);
    expect(t.boxes.has(old), "the old sandbox is kept").toBe(true);
  }, 300_000);

  // Tasks of a project can share a folder, and so a sandbox. Its entry is then the last task's.
  boxIt.each(["is gone", "is not seen destroyed"])("goes on in the task's saved conversation when another task's turn from that sandbox is only on this server, and the sandbox %s", async sandbox => {
    const remote = "https://git.example.invalid/team/", directory = await mkdtemp(join(fixture.current.runtimeRoot, "shared-")), projectId = randomUUID(), other = randomUUID();
    await mkdir(join(directory, "bin")); await mkdir(join(directory, "ledger.git"));
    await writeFile(join(directory, "bin/git"), `#!/bin/sh
exec /usr/bin/git -c 'url.file://${directory}/.insteadOf=${remote}' -c protocol.file.allow=always "$@"
`, { mode: 0o755 });
    const git = (...args: string[]) => execFileSync("/usr/bin/git", ["-C", join(directory, "ledger.git"), "-c", "user.name=T", "-c", "user.email=t@example.invalid", ...args]);
    git("init", "--quiet", "--initial-branch=main"); git("commit", "--quiet", "--allow-empty", "-m", "First");
    const path = process.env.PATH!;
    vi.stubEnv("PATH", `${join(directory, "bin")}:${path}`);
    try {
      await t.db.insert(projects).values({ id: projectId, companyId: t.companyId, name: "Ledger", status: "in_progress" });
      const [shared] = await t.db.insert(projectWorkspaces).values({ companyId: t.companyId, projectId, name: "ledger", repoUrl: `${remote}ledger.git`, isPrimary: true }).returning();
      await t.db.update(issues).set({ projectId, projectWorkspaceId: shared!.id }).where(eq(issues.id, t.issueId));
      await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Check the other ledger", status: "in_progress", priority: "medium", projectId, projectWorkspaceId: shared!.id,
        assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
      const [first] = await t.wake();
      await t.say(SECOND);
      await ended();
      expect((await t.runs()).map(run => run.status), await seen()).toEqual(["succeeded", "succeeded"]);
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).filter(row => row.status === "current").map(row => row.runId),
        { timeout: 60_000 }).toEqual([(await t.runs()).at(-1)!.id]);
      await closeSession();
      refuseSaves();
      t.workOn(other);
      await t.say("Work of the other task.");
      await ended();
      t.workOn(t.issueId);
      const theirs = await lastLease(other);
      expect(theirs.providerLeaseId, "in the same sandbox").toBe((await lastLease()).providerLeaseId);
      await expect.poll(() => copies().map(copy => copy.runId), { timeout: 60_000 }).toContain(theirs.heartbeatRunId);
      await markUnsaved(theirs);
      await fallenStart();
      const old = sandbox === "is gone" ? null : sandboxOutOfReach();
      if (!old) await loseSandbox();
      await expectAnswerInOldConversation(first!);
      expect(ledger().at(-1)).toBe("turn 1\nturn 2\nturn 1\nturn 3\n");
      // It can hold the only copy of the other task's turn.
      if (old) expect(t.boxes.has(old), "the old sandbox is kept").toBe(true);
    } finally { vi.stubEnv("PATH", path); }
  }, 300_000);

  // Nothing of this changes. No start gets a sandbox that may still be at work, and none takes a copy that is not the whole conversation.
  boxIt("begins no second Runner beside a sandbox that the provider does not see destroyed", async () => {
    const { second } = await secondTurnOnlyHere(), [old] = [...t.boxes.keys()];
    await closeSession();
    await fallenStart();
    t.provider.resume = id => id === old ? "expired" : undefined;
    t.provider.inspect = () => "unknown";
    await press();
    await ended();
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "failed", errorCode: "native_provider_state_incompatible" });
    expect(await t.heard(WORDS)).toBe(0);
    expect(t.boxes.has(old!), "the old sandbox is kept").toBe(true);
    const entry = (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id)))[0]!;
    expect(entry, "and its entry stays open").toMatchObject({ status: "retained", metadata: { reusableSandboxKeptAfterReplacement: { stopAfterWindow: true } } });
    expect(copies().map(copy => copy.runId), "the copy is still there").toEqual([second.id]);
  }, 300_000);

  boxIt.each(["is damaged", "lacks the last turn", "is not there"] as const)("does as before when this server's copy %s", async copy => {
    const { first } = await secondTurnOnlyHere();
    await closeSession();
    await fallenStart();
    await loseSandbox();
    const [{ root } = { root: "" }] = copies(), history = join(root, "runner/pi-sessions/model/session.jsonl");
    if (copy === "is damaged") writeFileSync(history, readFileSync(history, "utf8").slice(0, -20));
    else rmSync(root, { recursive: true, force: true });
    // The save of the first turn, as this server has it from the store.
    if (copy === "lacks the last turn") await cp(join(root, "../../current"), root, { recursive: true });
    await press();
    await meanwhile();
    // Only a copy that names the last turn, and doesn't open, takes a second press.
    if (copy === "is damaged") {
      expect(await t.heard(WORDS), await seen()).toBe(0);
      await press();
      await meanwhile();
    }
    const last = (await t.runs()).at(-1)!, turn = (await t.turns()).at(-1)!, [opened] = await t.opens();
    expect(last.status, await seen()).toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
    expect(folder(last), "the task's own folder").toBe(folder(first));
    expect(ledger().at(-1), "with every line").toMatch(/^turn 1\nturn 2\nturn \d\n$/);
    if (copy === "is damaged") expect(turn).toMatchObject({ before: 0 });
    else expect(turn, "from the last saved turn").toMatchObject({ thread: opened!.thread, before: 1 });
    expect(await said(), "she is told").toEqual([expect.stringMatching(copy === "is damaged" ? /^New session/ : /goes on without its answer/)]);
  }, 400_000);

  boxIt("does as before when the sandbox no longer fits its environment", async () => {
    const { first, second } = await secondTurnOnlyHere();
    await closeSession();
    await fallenStart();
    const [{ config }] = await t.db.select({ config: environments.config }).from(environments).where(eq(environments.id, t.environmentId)) as [{ config: Record<string, unknown> }];
    await t.db.update(environments).set({ config: { ...config, timeoutMs: 310_000 } }).where(eq(environments.id, t.environmentId));
    await loseSandbox();
    await press();
    await ended();
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "failed", errorCode: "native_provider_state_incompatible" });
    expect((await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id)))[0]!.status, "its entry is left alone").toBe("retained");
    await advanceStoredTime(t.db, 5 * 60_000, { betweenStarts: true });
    await press();
    await meanwhile();
    const last = (await t.runs()).at(-1)!;
    expect(last.status, await seen()).toBe("succeeded");
    expect(folder(last), "the task's own folder").toBe(folder(first));
    expect(ledger().at(-1), "with every line").toBe("turn 1\nturn 2\nturn 1\n");
    expect((await t.turns()).at(-1)).toMatchObject({ before: 0 });
    expect(await said()).toEqual([expect.stringMatching(/^New session/)]);
  }, 400_000);
});
