// Fork: a person's Retry, or the server's own next run, after runs that failed in setup, before any Runner existed. When
// the task's folder cannot come along, the saved conversation cannot either: that run must answer in a new one. Real queue, worker, PostgreSQL,
// executor and Runner; the provider is a stand-in at its plug-in's RPC edge.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentTaskSessions, authUsers, companyMemberships, environmentLeases, heartbeatRuns, issueComments, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { retiredOpeningReset } from "../fresh-workspace-continuation.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { PluginWorkerUnavailableError } from "../plugin-worker-unavailable-error.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { preTurnRetrySession } from "./pre-turn-session.js";

const WORDS = "Check April too.", MORE = "And May, please.";
type Run = Awaited<ReturnType<Awaited<ReturnType<typeof refusingSandboxTask>>["runs"]>>[number];

describeEmbeddedPostgres("the next run after setup failed", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one, with this one's boxes.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
  });
  afterEach(async () => { await t?.close(); });

  /** The first box, or every one, refuses the calls this names, until the returned function lets it work again. */
  function refuse(when: (method: string, params: Record<string, unknown>) => boolean | Promise<boolean>,
    refusal: () => Error = () => new JsonRpcCallError({ code: -32000, message: "Boat refused: the transfer was refused" }), everyBox = false) {
    const [box] = [...t.boxes.keys()], call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    let refusing = true;
    t.pluginWorkerManager.call = (async (plugin: string, method: string, params: Record<string, unknown>, ...rest: never[]) => {
      const lease = params.lease as { providerLeaseId?: string } | undefined;
      if (refusing && (everyBox || (lease?.providerLeaseId ?? params.providerLeaseId) === box) && await when(method, params))
        throw refusal();
      // As the provider's plug-in does it: a release stops the box and says so. Without that word nobody may use the folder again.
      if (everyBox && method === "environmentReleaseLease") method = "environmentStopLease";
      return (call as (...args: unknown[]) => Promise<unknown>)(plugin, method, params, ...rest);
    }) as never;
    return () => { refusing = false; };
  }

  const transfers = (method: string) => method === "environmentSyncOut" || method === "environmentSyncIn";
  /** The first command of setup that writes into the box. */
  const writesInSetup = (method: string, params: Record<string, unknown>) =>
    method === "environmentExecute" && (params.args as string[] | undefined)?.[1] === "exec sh -s";
  /** The provider's plug-in was not running for a moment. The server starts such a run again by itself. */
  const pluginRestarts = () => new PluginWorkerUnavailableError({ pluginId: "boat", workerStatus: "stopped", message: "Plugin worker unavailable" });

  /** The server's own periodic work once five more minutes have passed. */
  async function fiveMinutesLater() {
    for (const table of ["agent_wakeup_requests", "heartbeat_runs", "issue_recovery_actions"]) {
      const columns = await t.db.execute(sql`select column_name from information_schema.columns where table_name = ${table}
        and table_schema = 'public' and data_type = 'timestamp with time zone'`) as unknown as Array<{ column_name: string }>;
      await t.db.execute(sql`update ${sql.identifier(table)} set ${sql.join(columns.map(({ column_name: name }) =>
        sql`${sql.identifier(name)} = ${sql.identifier(name)} - interval '5 minutes'`), sql`, `)}`);
    }
    // The order of starts goes by when each was claimed, so the claims grow older with their runs.
    await t.db.execute(sql`update native_run_finalizations set created_at = created_at - interval '5 minutes'`);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      t.heartbeat.resumeRemoteStopComments, true) ?? []);
    await t.heartbeat.drainActiveRunExecutions();
    const later = new Date(Date.now() + 60 * 60_000);
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await t.heartbeat.reconcileStrandedAssignedIssues();
    await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
    await t.heartbeat.promoteDueScheduledRetries(later);
    return t.drain();
  }

  const waiting = async () => (await t.runs()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status));
  /** Every pass waits for the turns themselves, so a slow turn is no fault here. The case's own limit ends it. */
  async function settled() {
    while (await waiting()) await t.drain();
    return t.runs();
  }

  /** What the person reads above the new conversation. */
  async function newSessionNotes(run: Run) {
    return (await t.db.select().from(issueComments).where(sql`${issueComments.issueId} = ${t.issueId}
      and ${issueComments.metadata}->>'sourceRunId' = ${run.id} and ${issueComments.presentation}->>'kind' = 'system_notice'`)).map(note => note.body);
  }
  const LOST = expect.stringContaining("Your last turn couldn't be saved");

  /** One press of the board's Retry button, and the run it starts. */
  async function press(userId: string) {
    const failed = (await t.runs()).at(-1)!;
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId] };
      next();
    });
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    app.use("/api", issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID() });
    expect(response.status, response.body.error).toBeLessThan(300);
    // The answer can come before the run is there. Its turn is waited for apart: the time a turn takes says nothing about the press.
    await expect.poll(async () => (await t.runs()).at(-1)!.id, { timeout: 20_000 }).not.toBe(failed.id);
    return (await t.drain()).at(-1)!;
  }

  boxIt.each(["one press", "two presses at once", "a press beside a message"])("answers %s exactly one time after a command of setup failed", async how => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const working = refuse(writesInSetup);
    await t.say(WORDS);
    expect((await t.drain()).at(-1)).toMatchObject({ status: "failed", errorCode: "setup_failed", runtimeMode: "legacy" });
    working();
    const [answered] = await Promise.all([press(t.owner), how === "two presses at once" ? press(t.owner) : null,
      how === "a press beside a message" ? t.say(MORE) : null]);
    if (how === "one press") expect(answered.status, answered.error ?? "first press").toBe("succeeded");
    const runs = await settled();
    expect(runs.at(-1)?.status, runs.at(-1)?.error ?? "answer").toBe("succeeded");
    expect(runs.filter(run => run.status === "failed")).toHaveLength(1);
    expect(await t.heard(WORDS)).toBe(1);
    // Every turn was saved, and the task keeps its own folder: the conversation goes on.
    if (how === "one press") {
      expect(answered.nativeSessionId).toBe(first!.nativeSessionId);
      expect(await newSessionNotes(answered)).toEqual([]);
    }
    if (how === "a press beside a message") expect(await t.heard(MORE)).toBe(1);
    else expect(await t.answerCount()).toBe(2);
  }, 120_000);

  boxIt("the server's own next run keeps the conversation when the same box and folder come back", async () => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const working = refuse(writesInSetup, pluginRestarts);
    await t.say(WORDS);
    await t.drain();
    const failed = (await t.runs())[1]!;
    expect(failed).toMatchObject({ status: "failed", errorCode: "plugin_worker_unavailable", runtimeMode: "legacy" });
    working();
    for (let n = 0; n < 5 && await waiting(); n++) await fiveMinutesLater();
    const next = (await t.runs()).find(run => run.retryOfRunId === failed.id);
    expect(next?.status, next?.error ?? "the server's own next run").toBe("succeeded");
    expect(next!.contextSnapshot?.preTurnRetrySession).toMatchObject({ receivingRunId: next!.id });
    expect(next!.nativeSessionId).toBe(first!.nativeSessionId);
    expect([...t.boxes.keys()]).toHaveLength(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 120_000);

  /** The pinned conversation is let go only for a folder that is proven to be another one, by its own receiver. */
  async function onlyAnotherFolderLetsGo(first: Run, failed: Run) {
    const binding = { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, runId: failed.id };
    const run = { id: randomUUID(), companyId: t.companyId, agentId: t.agentId, responsibleUserId: t.owner };
    const pin = { ...await preTurnRetrySession(t.db, { ...binding, retry: "task" }), receivingRunId: run.id };
    expect(pin).toMatchObject({ sessionId: first.nativeSessionId });
    const input = parseNativeExecutionInput(first.runnerProfileJson!.nativeExecutionInput);
    const root = (first.runnerProfileJson!.sessionCheckpoint as { workingDirectory: string }).workingDirectory;
    const lease = { companyId: t.companyId, heartbeatRunId: run.id, issueId: t.issueId, providerLeaseId: randomUUID() as string,
      executionWorkspaceId: input.binding.executionWorkspaceId };
    const other = { ...lease, executionWorkspaceId: randomUUID() };
    const reset = (box: typeof lease | (Omit<typeof lease, "executionWorkspaceId"> & { executionWorkspaceId: null }), cwd: string | null = root,
      held: Record<string, unknown> = pin) => retiredOpeningReset(t.db, run, box, held, failed.id, cwd);
    expect(await reset(other), "another folder").toBe("missing");
    expect(await reset(lease, "/box/elsewhere"), "another root").toBe("missing");
    // The second turn has no copy of its own, so its loss is told. With a copy only the folder moved.
    const copies = eq(nativeHarnessBackups.issueId, t.issueId);
    const [copy] = await t.db.select().from(nativeHarnessBackups).where(and(copies, eq(nativeHarnessBackups.status, "current")));
    expect(copy!.runId).toBe(first.id);
    await t.db.update(nativeHarnessBackups).set({ runId: pin.lastRunId! }).where(eq(nativeHarnessBackups.id, copy!.id));
    expect(await reset(other), "another folder, the last turn saved").toBe("moved");
    expect(await reset(lease), "the same folder, the last turn saved").toBe(false);
    await t.db.update(nativeHarnessBackups).set({ runId: first.id }).where(eq(nativeHarnessBackups.id, copy!.id));
    expect(await reset(lease), "the same folder in a new box").toBe(false);
    expect(await reset({ ...lease, executionWorkspaceId: null }, null), "an unknown folder").toBe(false);
    expect(await reset(other, root, { ...pin, lastRunId: randomUUID() }), "a changed writer").toBe(false);
    expect(await reset(other, root, { ...pin, receivingRunId: randomUUID() }), "another receiver").toBe(false);
    expect(await reset(other, root, { ...pin, refused: true }), "a conversation already refused").toBe(false);
    const { id, resultJson, runnerProfileJson } = failed;
    for (const [name, change] of [
      ["its own session", { nativeSessionId: randomUUID() }],
      ["its own checkpoint", { runnerProfileJson: { ...runnerProfileJson, sessionCheckpoint: { identity: { runId: id } } } }],
      ["its own receipt that work started", { resultJson: { ...resultJson, executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } }],
    ] as const) {
      await t.db.update(heartbeatRuns).set(change).where(eq(heartbeatRuns.id, id));
      expect(await reset(other), name).toBe(false);
      await t.db.update(heartbeatRuns).set({ nativeSessionId: null, runnerProfileJson, resultJson }).where(eq(heartbeatRuns.id, id));
    }
    const [old] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, failed.id));
    // No Runner ever ran in that box, so it may be the same one again: only its folder counts.
    const same = { ...other, providerLeaseId: old!.providerLeaseId! };
    expect(await reset(same), "another folder in the same box").toBe("missing");
    expect(await reset({ ...same, executionWorkspaceId: lease.executionWorkspaceId }), "the same folder in the same box").toBe(false);
    const row = (values: Partial<typeof environmentLeases.$inferInsert>, id = old!.id) =>
      t.db.update(environmentLeases).set(values).where(eq(environmentLeases.id, id));
    await row({ metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination'` as never });
    expect(await reset(other), "a box without its stop receipt").toBe(false);
    expect(await reset(same), "the same box without its stop receipt").toBe(false);
    await row({ metadata: old!.metadata });
    const [earlier] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.id));
    await row({ heartbeatRunId: failed.id, metadata: { ...earlier!.metadata, remoteExecutionTermination: remoteTerminationReceipt(
      { ...earlier!, heartbeatRunId: failed.id }, { providerLeaseId: earlier!.providerLeaseId, state: "stopped" }) } }, earlier!.id);
    expect(await reset(other), "two boxes").toBe(false);
    await row({ heartbeatRunId: first.id, metadata: earlier!.metadata }, earlier!.id);
    await row({ heartbeatRunId: first.id });
    expect(await reset(other), "no box left to prove stopped").toBe(false);
    await row({ heartbeatRunId: failed.id });
    // Any other start that failed before its turn still needs another box than its own.
    await t.db.update(heartbeatRuns).set({ runtimeMode: "native", nativeSessionId: first.nativeSessionId, nativeIssueId: t.issueId,
      runnerInstanceId: first.runnerInstanceId, errorCode: "native_session_interrupted" }).where(eq(heartbeatRuns.id, id));
    await t.db.insert(nativeRunFinalizations).values({ companyId: t.companyId, runId: id, issueId: t.issueId, phase: "terminal_failure",
      failureDetail: { beforeFirstTurn: true, providerEventsExist: false } } as typeof nativeRunFinalizations.$inferInsert);
    expect(await reset(other), "another failure, another box").toBe("missing");
    expect(await reset(same), "another failure, the same box").toBe(false);
    await t.db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id));
    await t.db.update(heartbeatRuns).set({ runtimeMode: failed.runtimeMode, nativeSessionId: null, nativeIssueId: failed.nativeIssueId,
      runnerInstanceId: null, errorCode: failed.errorCode }).where(eq(heartbeatRuns.id, id));
    const [saved] = await t.db.delete(agentTaskSessions).where(eq(agentTaskSessions.taskKey, t.issueId)).returning();
    expect(await reset(other), "after Reset Sessions").toBe(false);
    await t.db.insert(agentTaskSessions).values(saved!);
  }

  /** A second turn whose folder never leaves its box, and the message after it. The provider refuses every box's transfers: a new box can't take the
   * folder either, so the start for that message fails, whichever box it takes. `everyBox` false: only this one refuses, others take files.
   * `copied`: whether the conversation of the first turn was saved outside the box before that. */
  async function unsavedFolder(refused = async () => true, everyBox = true, copied = true) {
    // A real provider stops a box that is released, and says so. This stand-in says nothing, and then nobody can prove that stop.
    const call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    if (!everyBox) t.pluginWorkerManager.call = ((plugin: string, method: string, ...rest: unknown[]) =>
      (call as (...args: unknown[]) => Promise<unknown>)(plugin, method === "environmentReleaseLease" ? "environmentStopLease" : method, ...rest)) as never;
    if (!copied) t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/");
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    // Its conversation is saved a moment later. A busy machine needs longer, and then there would be none to lose.
    if (copied) await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 60_000 }).toContain("current");
    const working = refuse(async method => transfers(method) && await refused(), undefined, everyBox);
    await t.say("The second turn, never saved.");
    await t.drain();
    await t.say(WORDS);
    await t.drain();
    return { first, working };
  }

  /** The leases that one transaction wrote more than once to take a stopped sandbox. A second write checks the lease's foreign keys again, and waits there with the
   * lease in hand. The failing start's own end holds one of those rows and waits for the lease: PostgreSQL then ends one of the two. */
  async function takenWithTwoWrites() {
    // The counter stands in the database, which the cases share. It goes at the end, and at the start if a case before broke off.
    const takeDown = async () => { for (const counter of ["function if exists note_lease_write() cascade", "table if exists lease_writes"]) await t.db.execute(sql.raw(`drop ${counter}`)); };
    await takeDown();
    await t.db.execute(sql.raw("create table lease_writes (xact bigint not null, lease uuid not null)"));
    await t.db.execute(sql.raw(`create function note_lease_write() returns trigger language plpgsql as $$
      begin if new.status = 'pending_cleanup' then insert into lease_writes values (txid_current(), new.id); end if; return null; end $$`));
    await t.db.execute(sql.raw("create trigger note_lease_write after update on environment_leases for each row execute function note_lease_write()"));
    return async () => {
      const twice = (await t.db.execute(sql.raw("select lease from lease_writes group by xact, lease having count(*) > 1"))).length;
      await takeDown();
      return twice;
    };
  }

  /** Other boxes take files again. The one with the unsaved turn does not: once it did, its idle Runner saved that turn's conversation
   * within seconds, and the task rightly went on in it. */
  function othersWork(working: () => void) { working(); refuse(transfers); }

  // Such a box is left once its files are given up. Before, the next start began anew in a new folder of the same box, and failed there again.
  boxIt("answers by itself in another box when the one with the unsaved folder gives and takes no files any more", async () => {
    const { first } = await unsavedFolder(undefined, false);
    for (let n = 0; n < 12 && !await t.heard(WORDS); n++) await fiveMinutesLater();
    const last = (await t.runs()).at(-1)!;
    expect(await t.heard(WORDS), JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.error]))).toBe(1);
    expect(last.status, last.error ?? "answer").toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(first!.nativeSessionId);
    expect(await newSessionNotes(last), "the person reads that a new conversation began").toHaveLength(1);
    expect(t.boxes.size).toBe(2);
    expect((await t.runs()).filter(run => run.errorCode === "remote_workspace_restore_failed")).toEqual([]);
  }, 240_000);

  // The person writes while the server still tries to save that box's files. No clock is moved before that. Her message gives the files up,
  // and its start has no conversation to go on in. That box is no place for it either.
  boxIt.each([["was saved", true], ["was never saved", false]])("answers a message that comes while the files of such a box are still being given up, where the conversation before %s", async (_what, copied) => {
    await t.worksInFolder();
    const { first } = await unsavedFolder(undefined, false, copied), [old] = [...t.boxes.keys()];
    const place = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
    const ledger = (run: Run, box = place(run).providerLeaseId) => readFileSync(join(t.boxes.get(box)!.outside(place(run).remoteCwd), "ledger.txt"), "utf8");
    const spent = async () => (await t.runs()).some(run => run.errorCode === "native_workspace_sync_out_retry_exhausted");
    for (let n = 0; n < 6 && !await spent(); n++) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
    }
    expect(await spent(), "the save of the second turn is given up").toBe(true);
    // What becomes of the old box. Until the message is there, the server's own tries to save its files wake it and put it to sleep again.
    const calls: string[] = [], call = t.pluginWorkerManager.call.bind(t.pluginWorkerManager);
    t.pluginWorkerManager.call = ((plugin: string, method: string, params: { providerLeaseId?: string; lease?: { providerLeaseId?: string } }, ...rest: unknown[]) => {
      if (method === "environmentAcquireLease") calls.push("another box");
      else if (/(Resume|Stop|Release|Destroy)Lease$/.test(method) && (params.lease?.providerLeaseId ?? params.providerLeaseId) === old) calls.push(method);
      return (call as (...args: unknown[]) => Promise<unknown>)(plugin, method, params, ...rest);
    }) as never;
    await t.say(MORE);
    await t.drain();
    for (let n = 0; n < 12 && !await t.heard(MORE); n++) await fiveMinutesLater();
    const runs = await t.runs(), last = runs.at(-1)!, seen = JSON.stringify(runs.map(run => [run.status, run.errorCode, run.contextSnapshot?.forceFreshSession]));
    expect([await t.heard(WORDS), await t.heard(MORE)], seen).toEqual([1, 1]);
    expect(last.status, seen).toBe("succeeded");
    expect(runs.filter(run => run.errorCode === "remote_workspace_restore_failed"), "no start in the box that takes no files").toEqual([]);
    expect(t.boxes.size).toBe(2);
    expect(place(last).providerLeaseId, "another box").not.toBe(old);
    expect(place(last).workspaceId, "the same workspace").toBe(place(first!).workspaceId);
    expect(ledger(last), "it began from the last saved files").toBe("turn 1\nturn 1\n");
    expect(ledger(first!, old), "the old box stays, with what nobody could save").toBe("turn 1\nturn 2\n");
    expect(calls, "the old box is not destroyed").not.toContain("environmentDestroyLease");
    expect(calls.at(-1), "the new start neither wakes nor stops it").toBe("another box");
  }, 240_000);

  boxIt("the server's own next run answers in a new conversation when the unsaved folder stays behind", async () => {
    const failedStart = async () => (await t.runs()).find(run => run.status === "failed" && run.runtimeMode === "legacy");
    // The transfers work again as soon as the first start has failed. The server's next run can follow in the same pass, before the test looks.
    const { first } = await unsavedFolder(async () => !await failedStart()), takenTwice = await takenWithTwoWrites();
    for (let n = 0; n < 12 && !(await failedStart()); n++) await fiveMinutesLater();
    const failed = await failedStart();
    expect(failed?.errorCode).toBe("remote_workspace_restore_failed");
    for (let n = 0; n < 5 && await waiting(); n++) await fiveMinutesLater();
    const next = (await t.runs()).find(run => run.retryOfRunId === failed!.id);
    // Its previousRunId names an older run than the start it follows.
    expect(next?.contextSnapshot?.previousRunId).not.toBe(failed!.id);
    expect(next?.status, next?.error ?? "the server's own next run").toBe("succeeded");
    expect(next!.nativeSessionId).not.toBe(first!.nativeSessionId);
    expect(await newSessionNotes(next!)).toEqual([LOST]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await takenTwice(), "leases written twice to take their sandbox").toBe(0);
  }, 240_000);

  boxIt.each(["the person", "another person"])("answers the first press of %s in a new conversation when the unsaved folder stays behind", async who => {
    const { first, working } = await unsavedFolder();
    let last = (await t.runs()).at(-1)!;
    for (let n = 0; n < 12 && (last.errorCode !== "remote_workspace_restore_failed" || await waiting()); n++) last = (await fiveMinutesLater()).at(-1)!;
    expect(last).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed", runtimeMode: "legacy" });
    expect(await t.heard(WORDS)).toBe(0);
    if (who === "the person") await onlyAnotherFolderLetsGo(first!, last);
    othersWork(working);

    let presser = t.owner;
    if (who === "another person") {
      presser = randomUUID();
      await t.db.insert(authUsers).values({ id: presser, name: "Colleague", email: `${presser}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: presser, principalType: "user", status: "active", membershipRole: "owner" });
    }
    const answered = await press(presser);
    expect(answered.status, answered.error ?? "first press").toBe("succeeded");
    expect(answered.nativeSessionId).not.toBe(first!.nativeSessionId);
    expect(answered.contextSnapshot?.forceFreshSession).toBe(true);
    if (who === "the person") expect(await newSessionNotes(answered)).toEqual([LOST]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 240_000);
});
