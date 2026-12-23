// Fork: Retry on a task that works in a sandbox takes the road of a person's message. The failed start may have left no record of
// the task's saved folder; that is no reason to give the task another one, where its conversation cannot be opened. Real
// queue, worker, HTTP route, PostgreSQL, executor and Runner. Only the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { basename, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, executionWorkspaceSnapshots, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { remoteWorkspaceRunReferenceSchema, UNRECOVERED_FILES_NOTICE_KIND } from "@paperclipai/shared";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { updateSystemRecovery } from "../system-recovery.js";
import { failSystemRecovery, readSystemRecovery, SystemRecoveryFailure } from "../system-recovery-state.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And May, please.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Run = Awaited<ReturnType<Task["runs"]>>[number];
type Call = (plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]) => Promise<unknown>;

describeEmbeddedPostgres("Retry on a task that works in a sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  beforeEach(async () => { if (!boxSupported) return; t = await refusingSandboxTask(fixture); t.provider.reopenRecordedFolder = true; await t.worksInFolder(); });
  afterEach(async () => { await t?.close(); });

  const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${JSON.stringify(run.runnerProfileJson?.remoteWorkspace ?? null)} ${run.error ?? ""}`).join("\n");

  /** One finished turn: its files and its conversation are saved, its box is put to sleep. */
  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    return first!;
  }

  /** The provider refuses the calls this names for the first box, until the returned function lets it work again. */
  function refuse(when: (method: string, params: Record<string, any>) => boolean) {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      if (when(method, params)) throw new JsonRpcCallError({ code: -32000, message: "Boat refused: the transfer was refused" });
      return call(plugin, method, params, ...rest);
    };
    return () => { manager.call = call; };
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

  /** The server's own periodic work, five minutes later. */
  async function pass() {
    await t.heartbeat.drainActiveRunExecutions();
    // Retry is pressed through the route, which has a service of its own: its start can begin at any moment here.
    await advanceStoredTime(t.db, 5 * 60_000, { betweenStarts: true });
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    return t.drain();
  }

  async function answered(words: string) {
    await t.drain();
    for (let n = 0; n < 12 && !await t.heard(words); n++) await pass();
    expect(await t.heard(words), await seen()).toBe(1);
    return (await t.runs()).at(-1)!;
  }

  async function expectSameConversation(first: Run, last: Run, before: number[]) {
    const runs = await seen();
    expect.soft(last.status, runs).toBe("succeeded");
    expect.soft(last.nativeSessionId, runs).toBe(first.nativeSessionId);
    expect.soft(basename(folder(last).remoteCwd), runs).toBe(basename(folder(first).remoteCwd));
    expect.soft((await t.turns()).map(turn => turn.before), "each turn knew every turn before it").toEqual(before);
  }

  boxIt.each([
    ["an upload was refused", (method: string, params: Record<string, any>) => method === "environmentSyncIn" && JSON.stringify(params).includes("runtime-context.json")],
    ["no box was to be had", (method: string) => method === "environmentAcquireLease" || method === "environmentResumeLease"],
  ] as const)("goes on in the saved conversation after a start for which %s", async (_what, when) => {
    const first = await firstTurn(), working = refuse(when);
    await t.say(WORDS);
    await t.drain();
    working();
    expect((await t.runs())[1]).toMatchObject({ status: "failed" });
    expect(await t.heard(WORDS)).toBe(0);
    await press();
    await expectSameConversation(first, await answered(WORDS), [0, 1]);
    // And so does the next message.
    await t.say(MORE);
    await expectSameConversation(first, await answered(MORE), [0, 1, 2]);
  }, 240_000);

  // A start that never reached the folder says nothing against it. Any other reason for another folder stands, as on a task without a
  // folder in remote storage: each of these is one fact more on the same failed start.
  const note = (values: Record<string, unknown>) => (run: Run) => t.db.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(values)}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
  const profile = (values: Record<string, unknown>) => (run: Run) => t.db.update(heartbeatRuns).set({
    runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify(values)}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
  boxIt.each<[string, (run: Run, first: Run) => unknown]>([
    ["its files need a repair", note({ workspaceRestoreFailure: "restore_failed" })],
    ["it worked under the older way to save files", profile({ nativeWorkspaceSync: { state: "prepared" } })],
    ["it worked in another folder", (run, first) => profile({ remoteWorkspace: { ...folder(first), workspaceId: randomUUID() } })(run)],
    ["another task made the last save", async () => {
      const [other] = await t.db.insert(issues).values({ companyId: t.companyId, title: "Another task", status: "todo" }).returning();
      await t.db.update(workspaceOperations).set({ issueId: other!.id }).where(eq(workspaceOperations.companyId, t.companyId));
    }],
    ["its box could not be cleaned up", async (run, first) => {
      const [{ id: _id, ...lease }] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.id)) as [typeof environmentLeases.$inferSelect];
      await t.db.insert(environmentLeases).values({ ...lease, heartbeatRunId: run.id, providerLeaseId: randomUUID(), cleanupStatus: "failed" });
    }],
  ])("takes another folder after a start without a box when %s", async (_what, fact) => {
    const first = await firstTurn(), working = refuse(method => method === "environmentAcquireLease" || method === "environmentResumeLease");
    await t.say(WORDS);
    await t.drain();
    working();
    const fallen = (await t.runs())[1]!;
    expect(fallen).toMatchObject({ status: "failed" });
    await fact(fallen, first);
    await press();
    await t.drain();
    const last = (await t.runs()).at(-1)!, runs = await seen();
    expect(last.id, runs).not.toBe(fallen.id);
    const [task] = await t.db.select({ workspaceId: issues.executionWorkspaceId }).from(issues).where(eq(issues.id, t.issueId));
    expect(task!.workspaceId, runs).not.toBe(folder(first).workspaceId);
  }, 240_000);

  /** A real provider stops the box when it is released, and says so. The stand-in says nothing, and then nobody can prove that stop. */
  function releaseStopsBox() {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    manager.call = (plugin, method, params, ...rest) => call(plugin, method === "environmentReleaseLease" ? "environmentStopLease" : method, params, ...rest);
  }

  // The save is whole, and still no box takes it. A message can only try again. Retry was the way out, and stays it.
  boxIt("answers in a new folder when no box takes the saved files, however often", async () => {
    const first = await firstTurn();
    releaseStopsBox();
    t.provider.resume = () => "expired";
    refuse((method, params) => method === "environmentSyncIn" && JSON.stringify(params).includes("workspace.pcws"));
    await t.say(WORDS);
    await t.drain();
    for (let n = 0; n < 6 && !await t.heard(WORDS); n++) await pass();
    process.stdout.write(`BEFORE RETRY\n${await seen()}\n`);
    expect(await t.heard(WORDS), "no start had the files").toBe(0);
    for (let n = 0; n < 2 && !await t.heard(WORDS); n++) { await press(); await t.drain(); for (let k = 0; k < 6 && !await t.heard(WORDS); k++) await pass(); }
    process.stdout.write(`AFTER RETRY\n${await seen()}\n`);
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect(folder((await t.runs()).at(-1)!).workspaceId).not.toBe(folder(first).workspaceId);
  }, 240_000);

  // The start before had run the task's set-up command, and its box gave out no file until the server had used up its tries to save them.
  boxIt.each([["Retry", "its box"], ["a message", "its box"], ["Retry", "every box"], ["a message", "every box"]] as const)(
    "goes on in the saved conversation with %s once the server has used up its tries to save the files (%s refuses)", async (how, which) => {
    const first = await firstTurn(), box = folder(first).providerLeaseId;
    await t.db.execute(sql`update execution_workspaces set metadata = metadata || jsonb_build_object('config', coalesce(metadata->'config', '{}'::jsonb)
      || ${JSON.stringify({ runtimeProvisionCommand: "echo prepared >> setup.txt" })}::jsonb) where source_issue_id = ${t.issueId}`);
    const working = refuse((method, params) => (which === "every box" || (params.lease?.providerLeaseId ?? params.providerLeaseId) === box) && (method === "environmentSyncOut" || (method === "environmentSyncIn" && JSON.stringify(params).includes("runtime-context.json"))));
    await t.say(WORDS);
    await t.drain();
    const states = async () => (await t.holds()).map(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state).filter(Boolean);
    for (let n = 0; n < 16 && !(await states()).includes("exhausted"); n++) await pass();
    working();
    // With another box the server may have answered by itself in the meantime. Then nobody needs to press Retry.
    const answeredBefore = await t.heard(WORDS);
    if (how === "a message") await t.say(MORE); else if (!answeredBefore) await press();
    const last = await answered(how === "Retry" ? WORDS : MORE), turns = (await t.turns()).length;
    expect.soft(await t.heard(WORDS), "the first words were heard once").toBe(1);
    await expectSameConversation(first, last, Array.from({ length: turns }, (_turn, n) => n));
  }, 240_000);

  // The server is still trying to save what the failed start left when the person presses. The press waits for that, not longer
  // than the tries themselves last, and then goes on in the same conversation.
  boxIt.each([["the save then succeeds", true], ["the save never succeeds", false]] as const)(
    "goes on in the saved conversation when Retry is pressed while the failed start's files are still being saved and %s", async (_what, saves) => {
    const first = await firstTurn(), box = folder(first).providerLeaseId;
    await t.db.execute(sql`update execution_workspaces set metadata = metadata || jsonb_build_object('config', coalesce(metadata->'config', '{}'::jsonb)
      || ${JSON.stringify({ runtimeProvisionCommand: "echo prepared >> setup.txt" })}::jsonb) where source_issue_id = ${t.issueId}`);
    const inBox = (params: Record<string, any>) => (params.lease?.providerLeaseId ?? params.providerLeaseId) === box;
    const upload = (method: string, params: Record<string, any>) => method === "environmentSyncIn" && JSON.stringify(params).includes("runtime-context.json");
    let uploads = 0;
    const working = refuse((method, params) => inBox(params) && (method === "environmentSyncOut" || (upload(method, params) && ++uploads <= 2)));
    await t.say(WORDS);
    await t.drain();
    const states = async () => (await t.holds()).map(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state).filter(Boolean);
    for (let n = 0; n < 6 && !(await states()).length; n++) await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    expect(await states(), "the save is still under way").toContain("scheduled");
    if (saves) working();
    await press();
    const last = await answered(WORDS);
    await expectSameConversation(first, last, [0, 1]);
    expect(await t.runs(), "one start after the failed one").toHaveLength(3);
    // Nothing of the failed start holds the folder any more: the next message starts at once and goes on in it.
    await t.say(MORE);
    expect((await t.drain()).at(-1), await seen()).toMatchObject({ status: "succeeded" });
    await expectSameConversation(first, (await t.runs()).at(-1)!, [0, 1, 2]);
    expect(await t.heard(MORE)).toBe(1);
    expect(await t.runs()).toHaveLength(4);
  }, 240_000);

  /** As after a save that ends for good: the last start's files are lost, and nobody has to try again. */
  async function filesLostForGood() {
    const first = await firstTurn(), box = folder(first).providerLeaseId;
    await t.db.execute(sql`update execution_workspaces set metadata = metadata || jsonb_build_object('config', coalesce(metadata->'config', '{}'::jsonb)
      || ${JSON.stringify({ runtimeProvisionCommand: "echo prepared >> setup.txt" })}::jsonb) where source_issue_id = ${t.issueId}`);
    refuse((method, params) => (params.lease?.providerLeaseId ?? params.providerLeaseId) === box && (method === "environmentSyncOut"
      || (method === "environmentSyncIn" && JSON.stringify(params).includes("runtime-context.json"))));
    await t.say(WORDS);
    await t.drain();
    const saving = async () => (await t.holds()).find(hold => readSystemRecovery(hold.evidence)?.state === "scheduled");
    for (let n = 0; n < 6 && !await saving(); n++) await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const hold = (await saving())!, state = readSystemRecovery(hold.evidence)!;
    const source = { companyId: t.companyId, issueId: t.issueId, runId: state.sourceRunId, actionId: hold.id };
    expect(await updateSystemRecovery(t.db, source, state, failSystemRecovery(state, new SystemRecoveryFailure("historical_source_missing", "use_alternative_strategy")))).toBe(true);
    return { first, card: (await t.holds()).find(row => row.id === hold.id)! };
  }

  boxIt("says before and after Retry that it goes on from the last save, to the person and to the agent, once", async () => {
    const { first, card } = await filesLostForGood();
    expect(card.nextAction).toBe("Your agent's latest files couldn't be saved. Press Retry to continue from the last save, without the files changed since then.");
    await press();
    await expectSameConversation(first, await answered(WORDS), [0, 1]);
    const notices = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.metadata?.kind === UNRECOVERED_FILES_NOTICE_KIND);
    expect(notices.map(notice => notice.body)).toEqual(["Your agent is continuing from the last save. Files changed since then may be missing."]);
    await t.say(MORE);
    await expectSameConversation(first, await answered(MORE), [0, 1, 2]);
    expect((await t.turns()).map(turn => turn.text!.includes("The files changed after the last save were not brought over; do again what you need."))).toEqual([false, true, false]);
  }, 240_000);

  /** The task's saved files in the store: gone, or no longer the bytes that were saved. */
  async function spoilSavedFiles(how: "gone" | "damaged") {
    const saves = await t.db.select({ key: executionWorkspaceSnapshots.objectKey, size: executionWorkspaceSnapshots.byteSize }).from(executionWorkspaceSnapshots)
      .where(eq(executionWorkspaceSnapshots.companyId, t.companyId));
    let done = 0;
    for (const { key, size } of saves) if (key) {
      const answer = await fetch(`${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/maintenance-test/${key}`, how === "gone" ? { method: "DELETE" } : { method: "PUT", body: new Uint8Array(size!) });
      expect(answer.ok, `${answer.status}`).toBe(true); done++;
    }
    expect(done).toBeGreaterThan(0);
  }

  const notices = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.authorType === "system").map(comment => comment.body);
  /** The server's own work for an hour, and what looks for tasks that nobody works on. */
  async function anHour() {
    await t.drain();
    for (let n = 0; n < 12 && !await t.heard(WORDS); n++) { await pass(); await t.heartbeat.reconcileStrandedAssignedIssues(); await t.drain(); }
  }

  // The card was right when it was shown. When the person presses, the store has the saved files no more.
  boxIt("answers in a new folder and says so when the saved files are gone by the time Retry is pressed", async () => {
    const { first } = await filesLostForGood();
    await spoilSavedFiles("gone");
    await press();
    await anHour();
    const last = (await t.runs()).at(-1)!, runs = await seen();
    expect.soft(await t.heard(WORDS), runs).toBe(1);
    expect.soft(last.status, runs).toBe("succeeded");
    expect.soft(last.nativeSessionId, runs).not.toBe(first.nativeSessionId);
    const said = (await notices()).join("\n");
    expect.soft(said).toContain("Retry continued this task in a new workspace");
    expect(said).not.toContain("continuing from the last save");
  }, 240_000);

  // Nobody can see that before the files are opened. The turn cannot start, and nobody is told that it goes on.
  boxIt("does not say that it goes on from the last save when that save cannot be opened", async () => {
    await filesLostForGood();
    await spoilSavedFiles("damaged");
    await press();
    await anHour();
    expect((await t.runs())[2], await seen()).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    expect((await notices()).filter(body => body.includes("continuing from the last save"))).toEqual([]);
    const asks = (await t.holds()).filter(hold => hold.status === "active").map(hold => hold.nextAction);
    expect(asks, "a card asks the person").toEqual([expect.stringContaining("Press Retry")]);
    // That Retry does not try the same save again.
    await press();
    await anHour();
    expect.soft(await t.heard(WORDS), await seen()).toBe(1);
    expect((await notices()).filter(body => body.includes("continuing from the last save"))).toEqual([]);
  }, 240_000);
});
