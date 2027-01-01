// Fork: Retry on a task that works in a sandbox takes the road of a person's message. The failed start may have left no record of
// the task's saved folder; that is no reason to give the task another one, where its conversation cannot be opened. Real
// queue, worker, HTTP route, PostgreSQL, executor and Runner. Only the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { basename, join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeHarnessBackups, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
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
import { createSystemRecovery, failSystemRecovery, readSystemRecovery, SystemRecoveryFailure } from "../system-recovery-state.js";
import { filesNotBroughtOver } from "../last-save-notice.fork.js";
import { requestTaskRetry } from "../task-retry.js";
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
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    return first!;
  }

  /** The provider refuses the calls this names for the first box, until the returned function lets it work again. */
  function refuse(when: (method: string, params: Record<string, any>) => boolean, code: number = -32000) {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      if (when(method, params)) throw new JsonRpcCallError({ code, message: "Boat refused: the transfer was refused" });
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
  ] as const)("goes on in the saved conversation after a start for which %s, in a shared_workspace without a project or another task", async (_what, when) => {
    const first = await firstTurn(), working = refuse(when);
    const bound = await t.db.select({ mode: executionWorkspaces.mode, projectWorkspaceId: executionWorkspaces.projectWorkspaceId, taskId: issues.id }).from(issues)
      .innerJoin(executionWorkspaces, eq(executionWorkspaces.id, issues.executionWorkspaceId)).where(eq(executionWorkspaces.id, folder(first).workspaceId));
    expect(bound).toEqual([{ mode: "shared_workspace", projectWorkspaceId: null, taskId: t.issueId }]);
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

  // The Retry's own start finds no box in time, so the server owes the task the next start. Closing the failed start reads
  // `issue_work_products` before it plans that next start; the stale-lock sweep comes while the server is held there.
  boxIt.each(["nobody sweeps", "the lock sweep comes before that start is planned"])("starts a person's Retry again by itself when %s", async how => {
    const noBox = (method: string) => method === "environmentAcquireLease" || method === "environmentResumeLease";
    const first = await firstTurn();
    let working = refuse(noBox);
    await t.say(WORDS);
    await t.drain();
    working();
    const before = new Set((await t.runs()).map(run => run.id));
    working = refuse(noBox, PLUGIN_RPC_ERROR_CODES.TIMEOUT);
    let held!: () => void, release!: () => void;
    const holding = new Promise<void>(resolve => { held = resolve; }), released = new Promise<void>(resolve => { release = resolve; });
    const hold = t.db.transaction(async tx => {
      await tx.execute(sql`lock table issue_work_products in access exclusive mode`);
      held();
      await released;
    });
    await holding;
    let start: Run | undefined;
    try {
      await press();
      await expect.poll(async () => { start = (await t.runs()).find(run => !before.has(run.id) && run.status === "failed"); return Boolean(start); },
        { timeout: 60_000 }).toBe(true);
      if (how !== "nobody sweeps") await t.heartbeat.sweepStaleIssueLocks({ companyId: t.companyId, issueId: t.issueId });
    } finally { release(); await hold; }
    await t.drain();
    // The server itself chose to go on in the task's own folder.
    expect(await t.db.execute(sql`select payload->'taskRetry'->>'strategy' as strategy from agent_wakeup_requests
      where run_id = ${start!.id} and payload ? 'taskRetry'`)).toEqual([{ strategy: "continue" }]);
    expect((await t.runs()).find(run => run.retryOfRunId === start!.id)?.status, await seen()).toBe("scheduled_retry");
    working();
    const last = await answered(WORDS);
    expect(last.retryOfRunId).toBe(start!.id);
    await expectSameConversation(first, last, [0, 1]);
  }, 240_000);

  // A start that never reached the folder says nothing against it. Any other reason for another folder stands, as on a task without a
  // folder in remote storage: each of these is one fact more on the same failed start.
  const note = (values: Record<string, unknown>) => (run: Run) => t.db.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(values)}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
  const profile = (values: Record<string, unknown>) => (run: Run) => t.db.update(heartbeatRuns).set({
    runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify(values)}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
  boxIt.each<[string, (run: Run, first: Run) => unknown]>([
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

  // That save is whole and clean, so the task goes on with it. Only a save with unsafe content is left behind.
  boxIt("stays in its folder after a start without a box when its files need a repair", async () => {
    const first = await firstTurn(), working = refuse(method => method === "environmentAcquireLease" || method === "environmentResumeLease");
    await t.say(WORDS);
    await t.drain();
    working();
    const fallen = (await t.runs())[1]!;
    expect(fallen).toMatchObject({ status: "failed" });
    await note({ workspaceRestoreFailure: "restore_failed" })(fallen);
    await press();
    const last = await answered(WORDS), runs = await seen();
    expect(last.id, runs).not.toBe(fallen.id);
    expect(last.status, runs).toBe("succeeded");
    const [task] = await t.db.select({ workspaceId: issues.executionWorkspaceId }).from(issues).where(eq(issues.id, t.issueId));
    expect(task!.workspaceId, runs).toBe(folder(first).workspaceId);
  }, 240_000);

  /** A real provider stops the box when it is released, and says so. The stand-in says nothing, and then nobody can prove that stop. */
  function releaseStopsBox() {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    manager.call = (plugin, method, params, ...rest) => call(plugin, method === "environmentReleaseLease" ? "environmentStopLease" : method, params, ...rest);
  }

  // The save is whole, and still no box takes it. A message can only try again, an agent's too. The person's first Retry tries once more.
  // The card then says what the next one goes on without, and that one answers. The save itself stays in the store.
  boxIt("answers the second Retry in a new folder when no box takes the saved files, and says so before", async () => {
    const first = await firstTurn();
    const [save] = await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, folder(first).snapshotId!));
    releaseStopsBox();
    t.provider.resume = () => "expired";
    refuse((method, params) => method === "environmentSyncIn" && JSON.stringify(params).includes("workspace.pcws"));
    const card = async () => (await t.holds()).filter(hold => hold.status === "active").map(hold => hold.nextAction);
    const hours = async () => { await t.drain(); for (let n = 0; n < 8 && !await t.heard(WORDS); n++) { await pass(); await t.heartbeat.reconcileStrandedAssignedIssues(); } };
    await t.say(WORDS);
    await hours();
    expect(await t.heard(WORDS), "no start had the files").toBe(0);
    expect(await card(), "before the first Retry").toEqual([expect.stringContaining("Press Retry")]);
    expect((await card())[0]).not.toContain("without them");
    await press();
    await hours();
    expect(await t.heard(WORDS), "nor had the first Retry").toBe(0);
    const [says] = await card();
    const date = /^The files saved on (.+) UTC could not be put back into a sandbox, so no agent work started\. Press Retry to continue without them, in a new conversation, or send a message to try them again\. That save is kept\.$/.exec(says ?? "")?.[1];
    expect(date, `${says}\n${await seen()}`).toMatch(/^[A-Z][a-z]{2} \d{1,2}, \d{4}, \d{2}:\d{2}$/);
    // The test's clock moves the stored times back, before the card is written and after it.
    const [{ savedAt }] = await t.db.select({ savedAt: executionWorkspaceSnapshots.createdAt }).from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, save!.id)) as [{ savedAt: Date }];
    expect(Date.parse(`${date} UTC`)).toBeGreaterThanOrEqual(savedAt.getTime() - 60_000);
    expect(Date.parse(`${date} UTC`)).toBeLessThanOrEqual(save!.createdAt.getTime());
    expect((await notices()).at(-1)).toContain(says);
    // An agent writes on the task. That start tries the save again, and does not go on without it.
    const before = (await t.runs()).length;
    await t.db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.agentId, body: MORE }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: t.agentId,
      payload: { issueId: t.issueId, commentId: comment!.id }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await hours();
    expect((await t.turns()).length, "nobody was answered in a new conversation").toBe(1);
    expect((await t.runs()).slice(before).filter(run => run.errorCode !== "remote_workspace_restore_failed" && run.status !== "cancelled"), await seen()).toEqual([]);
    await press();
    await hours();
    const last = (await t.runs()).at(-1)!, runs = await seen();
    expect(await t.heard(WORDS), runs).toBe(1);
    expect(last.status, runs).toBe("succeeded");
    expect(folder(last).workspaceId).not.toBe(folder(first).workspaceId);
    expect((await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, save!.id)))[0], "that save is kept").toMatchObject({ status: "committed", objectKey: save!.objectKey });
  }, 300_000);

  /** No box takes the saved files, neither for the message nor for the first Retry. */
  async function retryFailedToo() {
    const first = await firstTurn();
    releaseStopsBox();
    t.provider.resume = () => "expired";
    const working = refuse((method, params) => method === "environmentSyncIn" && JSON.stringify(params).includes("workspace.pcws"));
    await t.say(WORDS);
    await anHour();
    await press();
    await anHour();
    expect(await t.heard(WORDS), await seen()).toBe(0);
    expect((await t.holds()).filter(hold => hold.status === "active").map(hold => hold.nextAction)).toEqual([expect.stringContaining("Press Retry to continue without them")]);
    return { first, working };
  }

  // What the card offers besides Retry.
  boxIt("goes on from the saved files with a message once a box takes them, although the next Retry would leave them", async () => {
    const { first, working } = await retryFailedToo();
    working();
    await t.say(MORE);
    await expectSameConversation(first, await answered(MORE), [0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  // The server can retry by itself as well, for example once a usage limit has ended. That is no second press: it tries the save again.
  boxIt.each([["settled", false], ["open", true]] as const)("leaves the saved files at the person's second press only, not at a Retry of the server's own in between (the failed start's recovery is %s)", async (_what, open) => {
    const { first } = await retryFailedToo(), before = (await t.runs()).length;
    const fallen = (await t.runs()).at(-1)!;
    if (open) await t.db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence}
      || ${JSON.stringify({ runId: fallen.id, systemRecovery: createSystemRecovery(fallen.id) })}::jsonb` })
      .where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.status, "active")));
    const request = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorSource: "session", actorId: t.owner,
      observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID(), initiatedBy: "provider_limit_reset" });
    expect(request.accepted).toBe(true);
    await t.heartbeat.resumeTaskRetry(t.companyId, request.requestId!);
    await anHour();
    const own = (await t.runs()).slice(before), runs = await seen();
    expect(own.length, "that Retry has started").toBeGreaterThan(0);
    expect(own.filter(run => run.errorCode !== "remote_workspace_restore_failed" && run.status !== "cancelled"), runs).toEqual([]);
    expect(await t.heard(WORDS), runs).toBe(0);
    await press();
    await anHour();
    const last = (await t.runs()).at(-1)!;
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect(last.status, await seen()).toBe("succeeded");
    expect(folder(last).workspaceId).not.toBe(folder(first).workspaceId);
  }, 300_000);

  // The card asks what Retry asks. The server's own next try after that Retry can end for another reason: here nobody had a sandbox.
  boxIt("says that the next Retry goes on without the save, also when the last start did not get as far as the save", async () => {
    const first = await firstTurn();
    releaseStopsBox();
    t.provider.resume = () => "expired";
    let working = refuse((method, params) => method === "environmentSyncIn" && JSON.stringify(params).includes("workspace.pcws"));
    await t.say(WORDS);
    await anHour();
    await press();
    await t.drain();
    working();
    working = refuse(method => method === "environmentAcquireLease" || method === "environmentResumeLease");
    await anHour();
    const last = (await t.runs()).at(-1)!, runs = await seen();
    expect(last, runs).toMatchObject({ status: "failed" });
    expect(last.errorCode, runs).not.toBe("remote_workspace_restore_failed");
    const says = "Press Retry to continue without them, in a new conversation, or send a message to try them again. That save is kept.";
    expect.soft((await t.holds()).filter(hold => hold.status === "active").map(hold => hold.nextAction), runs).toEqual([expect.stringContaining(says)]);
    expect.soft((await notices()).at(-1)).toContain(says);
    working();
    await press();
    const answer = await answered(WORDS);
    expect(answer.nativeSessionId).not.toBe(first.nativeSessionId);
  }, 300_000);

  // The task can have two saves. A start that could not open the older one says nothing about the newer.
  boxIt("goes on from the save at Retry when the starts before could not open another one", async () => {
    const { first, working } = await retryFailedToo();
    await t.db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{remoteWorkspaceRestore,snapshotId}', to_jsonb(${randomUUID()}::text))` })
      .where(sql`${heartbeatRuns.companyId} = ${t.companyId} and ${heartbeatRuns.errorCode} = 'remote_workspace_restore_failed'`);
    working();
    await press();
    await expectSameConversation(first, await answered(WORDS), [0, 1]);
  }, 300_000);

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
    // The page hides a notice that names its run once a newer run is there, and after a Retry one always is.
    expect(notices[0]!.metadata).not.toHaveProperty("sourceRunId");
    // A start of that turn can fail after the notice. The next one still tells the agent, and finds the notice by the run it links to.
    const stopped = (notices[0]!.metadata as { sections: { rows: { label?: string; runId?: string }[] }[] }).sections[0]!.rows.find(row => row.label === "Stopped run")!.runId;
    const told = (previousRunId: unknown) => filesNotBroughtOver(t.db, { companyId: t.companyId, issueId: t.issueId, context: { explicitUserContinuation: { previousRunId } } });
    expect(await told(stopped)).toContain("were not brought over");
    expect(await told(first!.id), "another run's files").toBeNull();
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

  const notices = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt))).filter(comment => comment.authorType === "system").map(comment => comment.body);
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
  // The provider says that the box has stopped, so all this happens before the card of the start before has aged. That card is about work
  // that the person has already gone on from: it must not stand in the way of what the person has to do now.
  boxIt("does not say that it goes on from the last save when that save cannot be opened", async () => {
    releaseStopsBox();
    await filesLostForGood();
    await spoilSavedFiles("damaged");
    await press();
    await anHour();
    expect((await t.runs())[2], await seen()).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    expect((await notices()).filter(body => body.includes("continuing from the last save"))).toEqual([]);
    const asks = (await t.holds()).filter(hold => hold.status === "active").map(hold => hold.nextAction);
    expect(asks, "a card asks the person").toEqual([expect.stringMatching(/Press Retry to continue without them, in a new conversation\. That save is kept\.$/)]);
    // That Retry does not try the same save again.
    await press();
    await anHour();
    expect.soft(await t.heard(WORDS), await seen()).toBe(1);
    expect((await notices()).filter(body => body.includes("continuing from the last save"))).toEqual([]);
  }, 240_000);
});
