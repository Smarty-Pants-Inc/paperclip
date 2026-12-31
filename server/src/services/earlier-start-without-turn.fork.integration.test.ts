// Fork: a start falls before its turn, and the server takes its folder back from the sandbox. Before that it looks at every run that had this
// sandbox earlier. A start that fell while it was still being prepared has no save and no closing record, because it never had a turn. A good
// run from before the task got another folder has its save under another path. Neither says anything against today's folder: the task keeps its
// folder and its conversation. An earlier run that worked and was never saved still does. Real queue, worker, PostgreSQL, executor and Runner;
// only the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, asc, desc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { advanceStoredTimeBesideWork } from "../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createReusableLeaseHandoff } from "./environment-lease-handoff.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "./recovery/ownership-invariant-report.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { reconcileRetainedWorkspaces } from "./workspace-recovery.js";
import { inspectWorkspaceSource } from "./workspace-source-inspection.js";

type Call = (plugin: string, method: string, params: { args?: string[] }, ...rest: unknown[]) => Promise<unknown>;
type Run = typeof heartbeatRuns.$inferSelect;
const MAY = "And May?";

describeEmbeddedPostgres("a start that falls in a sandbox that others had before", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, original: Call;
  const manager = () => t.pluginWorkerManager as unknown as { call: Call };
  // The hooks run in this order: close the task while its database is still open.
  afterEach(async () => {
    if (!t) return;
    manager().call = original;
    // The next case moves the clock of the whole database. This one's task is over by then.
    await t.db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    await t.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    // Like the real plug-ins, a box resumed for one folder names that folder.
    t.provider.reopenRecordedFolder = true;
    original = manager().call;
  });

  const folder = (run: Run) => remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  const seen = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.runtimeMode} session=${run.nativeSessionId} folder=${(run.runnerProfileJson?.remoteWorkspace as { remoteCwd?: string } | undefined)?.remoteCwd}`).join("\n")
    + `\ntask ${(await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status}\n${(await t.holds()).map(hold => `${hold.cause} ${hold.status} ${hold.outcome} of ${hold.evidence.runId} saving ${(hold.evidence.systemRecovery as { state?: string } | undefined)?.state}: ${hold.evidence.continuationDelivery} ${JSON.stringify(hold.evidence.freshContinuationCheck)}`).join("\n")}`;
  const downWhen = (when: (method: string, params: { args?: string[] }) => boolean | Promise<boolean>) => {
    let down = false;
    manager().call = async (plugin, method, params, ...rest) => {
      down ||= await when(method, params);
      if (down) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat request failed: 502 Bad Gateway" });
      return original(plugin, method, params, ...rest);
    };
  };
  /** Servers that share their work start a run a moment after it was asked for. The clock must not jump in between. */
  async function ended() {
    await expect.poll(async () => (await t.drain()).some(run => ["queued", "running"].includes(run.status)), { timeout: 20_000 }).toBe(false).catch(() => undefined);
    return t.runs();
  }
  async function turns(...words: string[]) {
    for (const body of words) {
      const known = (await t.runs()).length;
      await t.say(body);
      for (let i = 0; i < 20; i++) {
        const all = await ended();
        if (all.length > known && all.at(-1)!.finishedAt) break;
        await cleanUp();
        await advanceStoredTimeBesideWork(t.db, 30_000);
      }
      expect((await t.runs()).at(-1)!.status, await seen()).toBe("succeeded");
    }
    await look();
  }
  /** The server's regular looks at every task. They also close the note of an earlier start that fell. */
  async function look() {
    await runOwnershipReconciliationPass(t.db, { state: createOwnershipReportState(), record: true });
    await t.heartbeat.reconcileStrandedAssignedIssues();
  }
  /** Nobody wrote for a while: the server has closed the conversation and put the sandbox to sleep. */
  async function asleep() {
    const lease = eq(environmentLeases.providerLeaseId, [...t.boxes.keys()].at(-1)!);
    await expect.poll(async () => {
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(lease);
      await cleanUp();
      const [newest] = await t.db.select().from(environmentLeases).where(lease).orderBy(desc(environmentLeases.acquiredAt)).limit(1);
      return (newest!.metadata as { remoteExecutionTermination?: { state?: string } }).remoteExecutionTermination?.state;
    }, { timeout: 60_000 }).toBe("stopped");
  }
  const cleanUp = async () => {
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
  };
  /** The server wakes the task's agent by itself. The provider is gone as soon as the start has its folder: the start falls while it is still being prepared. */
  async function fallsWhilePreparing(): Promise<Run> {
    await asleep();
    downWhen(async method => {
      const run = (await t.runs()).at(-1)!;
      return method === "environmentExecute" && run.status === "running" && run.runtimeMode === "legacy" && run.runnerProfileJson?.remoteWorkspace != null;
    });
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed", payload: { issueId: t.issueId },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: "issue.continuation_recovery" } });
    await ended();
    manager().call = original;
    const fallen = (await t.runs()).at(-1)!;
    expect(fallen, await seen()).toMatchObject({ status: "failed", runtimeMode: "legacy", runtimeModeResolvedAt: null, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fallen.id)), "it never got a coordinator").toEqual([]);
    expect(folder(fallen).state).toBe("prepared");
    return fallen;
  }
  /** What another way of the server does with such a folder when it can't tell what is in it. The next start gets a new one in the same sandbox. */
  async function folderGivenUp(fallen: Run) {
    await t.db.transaction(async tx => {
      const [space] = await tx.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, folder(fallen).workspaceId));
      const authority = readRemoteWorkspaceAuthority(space!.metadata)!;
      await abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: t.companyId, workspaceId: space!.id, runId: fallen.id, epoch: authority.epoch, snapshotId: authority.snapshotId, location: authority.location! });
    });
    // Asked for no folder of its own, the box opens where it always does. The new folder then lies beside the old one.
    t.provider.reopenRecordedFolder = false;
  }
  /** The person writes. The provider goes down when the server looks at the agent's files in the box: this start falls before its turn, and no server had claimed it. */
  async function fallsBeforeItsTurn(): Promise<Run> {
    const known = (await t.runs()).length;
    await asleep();
    downWhen((method, params) => method === "environmentExecute" && (params.args ?? []).join(" ").includes("const probe="));
    await t.say(MAY);
    const last = async () => { const all = await ended(); return all.length > known && all.at(-1)!.finishedAt ? all.at(-1)! : null; };
    for (let i = 0; i < 20 && !await last(); i++) {
      await cleanUp();
      await advanceStoredTimeBesideWork(t.db, 30_000);
    }
    manager().call = original;
    const fallen = (await t.runs()).at(-1)!;
    expect(fallen, await seen()).toMatchObject({ status: "failed", runtimeMode: "native", errorCode: "native_continuation_requires_reconciliation" });
    expect((await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, fallen.id)))[0], "never claimed").toMatchObject({ attempt: 0, controllerGeneration: 0 });
    return fallen;
  }
  const fileHold = async (run: Run) => (await t.holds()).find(hold => hold.evidence.runId === run.id && hold.evidence.workspaceRestoreRecovery != null)!;
  /** The server's own passes, 30 seconds apart, until the task has gone on. */
  async function serverGoesOn(fallen: Run) {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    const wentOn = async () => { const last = (await ended()).at(-1)!; return last.id !== fallen.id && last.status === "succeeded" ? last : null; };
    for (let round = 0; round < 24 && !await wentOn(); round++) {
      // The files come first, as at our own server when the interruption waits for its turn.
      await cleanUp();
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await look();
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      // A start that these passes made must not meet the change of the clock.
      if (await wentOn()) break;
      await advanceStoredTimeBesideWork(t.db, 30_000);
    }
    const last = await wentOn();
    expect(last, await seen()).not.toBeNull();
    return last!;
  }
  async function keptBoth(good: Run, fallen: Run, conversations = 1) {
    const last = await serverGoesOn(fallen);
    expect.soft((await fileHold(fallen))?.evidence.retainedSourceFallback, "the folder was not given up").toBeUndefined();
    expect.soft(last.nativeSessionId, await seen()).toBe(good.nativeSessionId);
    expect.soft(folder(last).remoteCwd, await seen()).toBe(folder(good).remoteCwd);
    const opens = await t.opens();
    expect.soft(opens.filter(open => open.event === "start"), "the model began no other conversation").toHaveLength(conversations);
    expect(await t.heard(MAY), "the message is heard once").toBe(1);
  }

  boxIt("keeps folder and conversation when a start before it fell while it was being prepared", async () => {
    await turns("Check March.");
    await fallsWhilePreparing();
    await turns("Check April too.");
    const runs = await t.runs(), good = runs.at(-1)!;
    expect(folder(good).remoteCwd, "the same folder").toBe(folder(runs[0]!).remoteCwd);
    await keptBoth(good, await fallsBeforeItsTurn());
  }, 280_000);

  boxIt("keeps both when the two starts fell one right after the other, and the person writes again", async () => {
    await turns("Check March.", "Check April too.");
    const good = (await t.runs())[1]!;
    await fallsWhilePreparing();
    const fallen = await fallsBeforeItsTurn(), runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let round = 0; round < 10 && !["complete", "exhausted"].includes(String((await fileHold(fallen)).evidence.systemRecovery && ((await fileHold(fallen)).evidence.systemRecovery as { state?: string }).state)); round++) {
      await cleanUp();
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await advanceStoredTimeBesideWork(t.db, 30_000);
    }
    await turns("Please go on.");
    const last = (await t.runs()).at(-1)!;
    expect.soft((await fileHold(fallen)).evidence.retainedSourceFallback, "the folder was not given up").toBeUndefined();
    expect.soft(last.nativeSessionId, await seen()).toBe(good.nativeSessionId);
    expect.soft(folder(last).remoteCwd, await seen()).toBe(folder(good).remoteCwd);
    expect((await t.opens()).filter(open => open.event === "start"), "one conversation of the model").toHaveLength(1);
    expect(await t.heard("Please go on."), "the message is heard once").toBe(1);
  }, 280_000);

  boxIt("keeps both when that start's folder was given up and the task went on in another one", async () => {
    await turns("Check March.");
    await folderGivenUp(await fallsWhilePreparing());
    await turns("Check April too.");
    t.provider.reopenRecordedFolder = true;
    await turns("And check it again.");
    const runs = await t.runs(), good = runs.at(-1)!;
    expect(folder(good), "the same sandbox, another folder").toMatchObject({ providerLeaseId: folder(runs[0]!).providerLeaseId });
    expect(folder(good).remoteCwd).not.toBe(folder(runs[0]!).remoteCwd);
    // Giving the folder up had cost the first conversation.
    await keptBoth(good, await fallsBeforeItsTurn(), 2);
  }, 280_000);

  boxIt("still gives the folder up when a run before it had a turn and was never saved", async () => {
    await turns("Check March.");
    const [first] = await t.runs();
    await fallsWhilePreparing();
    await turns("Check April too.");
    const fallen = await fallsBeforeItsTurn();
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: { ...first!.runnerProfileJson, remoteWorkspace: { ...folder(first!), state: "prepared" } } }).where(eq(heartbeatRuns.id, first!.id));
    await serverGoesOn(fallen);
    expect((await fileHold(fallen)).evidence.retainedSourceFallback).toMatchObject({ failureCode: "allocation_ownership_ambiguous" });
    expect(await t.heard(MAY)).toBe(1);
  }, 280_000);

  boxIt("asks each earlier run of the sandbox for what it needs, and no more", async () => {
    await turns("Check March.");
    const unclaimed = await fallsWhilePreparing();
    await folderGivenUp(unclaimed);
    await turns("Check April too.");
    t.provider.reopenRecordedFolder = true;
    const [first, , good] = await t.runs(), fallen = await fallsBeforeItsTurn(), hold = await fileHold(fallen);
    const today = folder(fallen);
    const leaseOf = async (db: Db, run: Run) => (await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id)))[0]!;
    const verdict = (db: Db) => inspectWorkspaceSource(db, { companyId: t.companyId, issueId: t.issueId, runId: fallen.id, actionId: hold.id });
    /** What the look says with this one record changed. Nothing of it stays. */
    async function says(change?: (db: Db) => Promise<unknown>) {
      let answer: Awaited<ReturnType<typeof verdict>> | undefined;
      const undo = new Error("undo");
      await t.db.transaction(async tx => { await change?.(tx as unknown as Db); answer = await verdict(tx as unknown as Db); throw undo; }).catch(error => { if (error !== undo) throw error; });
      return "failureCode" in answer! ? answer.failureCode : answer!.status;
    }
    const run = (of: Run, fields: Partial<typeof heartbeatRuns.$inferInsert>) => (db: Db) => db.update(heartbeatRuns).set(fields).where(eq(heartbeatRuns.id, of.id));
    const inFolder = (of: Run, change: Record<string, unknown>) => run(of, { runnerProfileJson: { ...of.runnerProfileJson, remoteWorkspace: { ...folder(of), ...change } } });
    const closing = (of: Run, fields: Partial<typeof nativeRunFinalizations.$inferInsert>) => (db: Db) => db.update(nativeRunFinalizations).set(fields).where(eq(nativeRunFinalizations.runId, of.id));
    const event = (of: Run, eventType: string) => (db: Db) => db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: of.id, seq: 9_999, eventType });
    /** More good runs from before the folder was given up, in front of the first one: copies of its rows, handed over as the server does it. */
    const longer = (count: number) => async (db: Db) => {
      for (let i = 0; i < count; i++) {
        const [oldest] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.providerLeaseId, today.providerLeaseId),
          sql`not ${environmentLeases.metadata} ? 'reusableLeasePredecessor'`)).orderBy(asc(environmentLeases.acquiredAt));
        const id = randomUUID(), leaseId = randomUUID(), before = new Date(oldest!.acquiredAt.getTime() - 60_000);
        await db.insert(heartbeatRuns).values({ ...first!, id, wakeupRequestId: null, createdAt: before,
          runnerProfileJson: { ...first!.runnerProfileJson, remoteWorkspace: { ...folder(first!), leaseId, epoch: 1 } } });
        await db.insert(nativeRunFinalizations).values({ companyId: t.companyId, issueId: t.issueId, runId: id, phase: "committed" });
        const lease = { ...oldest!, id: leaseId, heartbeatRunId: id, acquiredAt: before, createdAt: before, releasedAt: oldest!.acquiredAt };
        const mark = createReusableLeaseHandoff(lease, oldest!), { reusableLeaseSuccessor: _next, ...metadata } = oldest!.metadata!;
        await db.insert(environmentLeases).values({ ...lease, metadata: { ...metadata, reusableLeaseSuccessor: mark } });
        await db.update(environmentLeases).set({ metadata: { ...oldest!.metadata, reusableLeasePredecessor: mark } }).where(eq(environmentLeases.id, oldest!.id));
      }
    };
    /** The start got as far as its coordinator's row, and no server claimed it. */
    const chosen = (attempt: number) => async (db: Db) => {
      await run(unclaimed, { runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: t.issueId, errorCode: "native_continuation_requires_reconciliation" })(db);
      await db.insert(nativeRunFinalizations).values({ companyId: t.companyId, issueId: t.issueId, runId: unclaimed.id, phase: "terminal_failure", attempt, controllerGeneration: attempt });
    };
    const recovery = (value: unknown) => run(unclaimed, { resultJson: { ...unclaimed.resultJson, executionRecovery: value } });
    const fine = "verified", unclear = "allocation_ownership_ambiguous";
    const table: Array<[string, string, ((db: Db) => Promise<unknown>)?]> = [
      ["as it is: a good run in the old folder, a start that fell unclaimed, a good run in today's", fine],
      ["eight good runs in the old folder", fine, longer(7)],
      ["the runs before it failed after their work was saved", fine, async db => {
        await run(first!, { status: "failed", errorCode: "adapter_failed" })(db);
        await run(good!, { status: "failed", errorCode: "native_warm_owner_handover_timeout" })(db);
        await closing(good!, { phase: "terminal_failure" })(db);
      }],
      ["the start got as far as its coordinator's row, and nobody claimed it", fine, chosen(0)],
      ["somebody claimed that start, and it asked for no Runner", fine, chosen(1)],
      ["somebody claimed that start, and it had asked for a Runner", unclear, async db => { await chosen(1)(db); await event(unclaimed, "native.process_start_requested")(db); }],
      // A record that is only missing is no proof.
      ["the start had chosen its Runner, and its coordinator's row is gone", unclear, run(unclaimed, { runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: t.issueId })],
      ["the time of that choice alone stands in its row", unclear, run(unclaimed, { runtimeModeResolvedAt: new Date() })],
      ["nothing says that the start fell before any work", unclear, recovery(undefined)],
      ["it says that work had begun", unclear, recovery({ kind: "bootstrap", providerWorkStarted: true })],
      ["a turn began", unclear, event(unclaimed, "turn.started")],
      ["a Runner was asked for", unclear, event(unclaimed, "native.process_start_requested")],
      ["it has a process", unclear, run(unclaimed, { processPid: 4242 })],
      ["it was a start of another kind of agent", unclear, run(unclaimed, { runnerProfileJson: { ...unclaimed.runnerProfileJson, adapterDispatch: { adapterType: "codex_local" } } })],
      ["it has not ended", unclear, run(unclaimed, { status: "running" })],
      ["its server still holds it", unclear, run(unclaimed, { controllerLeaseExpiresAt: new Date(Date.now() + 60_000) })],
      ["its sandbox is still held", unclear, async db => db.update(environmentLeases).set({ status: "active" }).where(eq(environmentLeases.id, (await leaseOf(db, unclaimed)).id))],
      // The run in the old folder had a turn: it needs its save, its closing record and its end.
      ["the run in the old folder was never saved", unclear, inFolder(first!, { state: "prepared" })],
      ["it has not ended", unclear, run(first!, { status: "running" })],
      ["its closing record is gone", unclear, db => db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id))],
      ["somebody still closes it", unclear, closing(first!, { leaseOwner: "somebody", leaseExpiresAt: new Date(Date.now() + 60_000) })],
      ["its folder is of another workspace", unclear, inFolder(first!, { workspaceId: randomUUID() })],
      ["its folder is of today's epoch", unclear, inFolder(first!, { epoch: today.epoch })],
      ["its folder lies inside today's", unclear, inFolder(first!, { remoteCwd: `${today.remoteCwd}/old` })],
    ];
    const answers: Array<[string, string]> = [];
    for (const [what, , change] of table) answers.push([what, await says(change)]);
    expect(answers).toEqual(table.map(([what, answer]) => [what, answer]));
  }, 280_000);
});
