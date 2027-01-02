// Fork: a start that takes a new box goes on with the same conversation, at whichever try it gets that far. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
import { desc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, environments, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { preparePredecessorRetirementFallback } from "../heartbeat/predecessor-retirement-fallback.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a start that takes a new box", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // Servers that overlap hear each other as in a deployment.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  afterEach(async () => { await stopSignals?.(); await t?.close(); });

  const saves = () => t.db.select({ runId: nativeHarnessBackups.runId, status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
    .where(eq(nativeHarnessBackups.issueId, t.issueId));
  /** The transfer that saves a session: out of its box into the server's backup folder. */
  const isSave = ({ direction, to }: { direction: string; to: string }) => direction === "out" && to.includes("/failover-backups/");
  /** Another image in the settings of the environment: the boxes made before no longer fit, a conversation goes on. */
  const changeEnvironment = () => t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` })
    .where(eq(environments.id, t.environmentId));

  type Wakeup = Parameters<typeof t.say>[2];
  /** One finished turn, its session held warm by the server that ran it, and its conversation saved. */
  async function firstTurn(wakeup?: Wakeup) {
    await t.say("Check March.", {}, wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await saves()).map(row => row.status), { timeout: 15_000 }).toContain("current");
    return first!;
  }
  /** One more finished turn whose save is refused: only its box holds it. */
  async function unsavedTurn(first: Awaited<ReturnType<typeof firstTurn>>, wakeup?: Wakeup) {
    let refused = 0;
    t.provider.refuse = transfer => isSave(transfer) && ++refused > 0;
    await t.say("Check May.", {}, wakeup);
    expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
    expect(await saves(), "only the first turn is saved").toEqual([{ runId: first.id, status: "current" }]);
    t.provider.refuse = () => false;
  }

  /** The server's own periodic work, with every wait it recorded already over, until the message has its answer. */
  async function untilAnswered(ms = 150_000) {
    const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;
    for (const end = Date.now() + ms; Date.now() < end && !await answered();) {
      const last = (await t.runs()).at(-1)!, later = new Date(Date.now() + 60 * 60_000);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
  }

  /** The person's message is answered in the same conversation: every turn known, every byte of its history there. */
  async function expectSameConversation(first: Awaited<ReturnType<typeof firstTurn>>) {
    await t.say(WORDS);
    await t.drain();
    await untilAnswered();
    const runs = await t.runs(), last = runs.at(-1)!, opens = await t.opens();
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`CONVERSATION before=${first.nativeSessionId} heard=${await t.heard(WORDS)} opens=${JSON.stringify(opens)}\n${seen}\n`);
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(opens.slice(1), seen).toEqual(opens.slice(1).map(() => ({ event: "resume", thread: opens[0]!.thread })));
    const turns = await t.turns();
    expect.soft(turns.map(turn => turn.before), "turns the model already knew").toEqual(turns.map((_, n) => n));
    expect.soft(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    const histories = (await t.histories()).filter(history => history !== null);
    expect.soft(histories.at(-1)!.startsWith(histories[0]!), "the whole history is in the last box").toBe(true);
    expect([...t.boxes.values()].reduce((sum, box) => sum + box.runners(), 0), "Runners alive in all").toBe(1);
  }

  boxIt.each(["waits once", "never waits"])("restores from a stopped box awaiting cleanup when the replacement %s", async mode => {
    const waits = mode === "waits once";
    const first = await firstTurn(waits ? (await t.otherServer()).wakeup : undefined);
    const { db, companyId, agentId, environmentId, issueId } = t;
    const leases = environmentService(db);
    const leaseFor = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, id)))[0]!;
    const owner = async (id: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id)))[0]!;
    await expect.poll(() => leaseFor(first.id), { timeout: 15_000 }).toMatchObject({
      status: expect.stringMatching(/^(retained|released)$/), metadata: { nativeHarnessBackup: expect.any(Object) } });
    const original = await leaseFor(first.id);
    const providerLeaseId = original.providerLeaseId!;
    // A failed opening inherited the box but did not start a Runner. Its row is the tip, not the keeper's.
    const [failed] = await db.insert(heartbeatRuns).values({ companyId, agentId, scopeKind: "issue", issueId, status: "running", startedAt: new Date(),
      runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: first.nativeSessionId }).returning();
    const source = await leases.acquireLease({ companyId, environmentId, issueId, heartbeatRunId: failed!.id,
      executionWorkspaceId: original.executionWorkspaceId, leasePolicy: "reuse_by_environment", provider: original.provider,
      providerLeaseId, replacesReusableLeaseId: original.id, metadata: { ...original.metadata, sandboxLeaseAcquisition: { outcome: "resumed" } } });
    expect(await preparePredecessorRetirementFallback(db, failed!, new NativePredecessorRetirementUnprovenError(
      first.id, providerLeaseId, new Error("close deferred")))).toMatchObject({ predecessorRunId: first.id });
    const [ended] = await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, failed!.id)).returning();
    await leases.releaseLease(source.id, "retained", { cleanupStatus: "success" });
    const stop = async () => {
      const stopped = await t.pluginWorkerManager.call(String(original.metadata!.pluginId), "environmentStopLease", {
        driverKey: original.provider!, companyId, environmentId, issueId, config: {}, providerLeaseId, resourceDisposition: "stop_and_retain" });
      const receipt = remoteTerminationReceipt(source, stopped)!;
      expect(receipt.state).toBe("stopped");
      // In the overlap the replacement has already queued destruction. Only its stop is settled.
      await leases.releaseLease(source.id, waits ? "pending_cleanup" : "released", {
        cleanupStatus: waits ? "failed" : "success", remoteExecutionTermination: receipt });
      return receipt;
    };
    if (!waits) {
      await closeWarmNativeSessionsForEnvironment({ db, environmentId, reason: "idle expiry" });
      await stop();
    }
    await t.say(WORDS);
    const [, , next] = await t.drain();
    const target = await leaseFor(next!.id);
    expect(target.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement" });
    expect(target.providerLeaseId).not.toBe(providerLeaseId);
    expect(await leaseFor(failed!.id)).toMatchObject({ status: "pending_cleanup", failureReason: "resume_failed" });
    if (waits) {
      expect(next!.status).toBe("running");
      expect((await owner(next!.id)).failureDetail).toMatchObject({ waitingForOwner: { runId: first.id } });
      expect(await t.histories()).toEqual([expect.any(String), null]);
      expect(await t.heard(WORDS)).toBe(0);
      await expect.poll(async () => (await owner(first.id)).failureDetail?.warmSessionClosed, { timeout: 30_000 }).toBeTruthy();
      const receipt = await stop();
      const tip = await leaseFor(failed!.id);
      expect(tip.metadata?.sandboxStopAndRetain).toBeUndefined();
      const stamp = readNativeHarnessBackupStamp(tip.metadata?.nativeHarnessBackup, providerLeaseId)!;
      expect(stamp.normalizedSessionId).toBe(first.nativeSessionId);
      // Vary just one fact in the waiting start. Roll back each probe, including any claim it might make.
      for (const danger of ["no stop", "early stop", "wrong lease", "no marker", "later work", PROCESS_START_REQUESTED, PROCESS_IDENTITY_RECORDED]) {
        const undo = new Error(danger);
        await db.transaction(async tx => {
          if (danger === "no marker") {
            await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'replaceBeforeReuse'` })
              .where(eq(environmentLeases.id, tip.id));
          } else if (danger.endsWith("stop") || danger === "wrong lease") {
            const termination = danger === "no stop" ? null : danger === "early stop"
              ? { ...receipt, confirmedAt: new Date(ended!.finishedAt!.getTime() - 1).toISOString() } : { ...receipt, leaseId: original.id };
            await tx.update(environmentLeases).set({ metadata: { ...tip.metadata, remoteExecutionTermination: termination } })
              .where(eq(environmentLeases.id, tip.id));
          } else {
            await appendHeartbeatRunEvent(tx as unknown as Db, { companyId, agentId, runId: danger === "later work" ? first.id : next!.id,
              eventType: danger === "later work" ? "turn.started" : danger, message: danger });
          }
          expect(await retiredSourceAuthorizesNativeBackupRestore(tx as unknown as Db, { companyId, currentRunId: next!.id,
            normalizedSessionId: stamp.normalizedSessionId, manifest: stamp, manifestSha256: stamp.manifestSha256,
            targetProviderLeaseId: target.providerLeaseId }), danger).toBe(false);
          throw undo;
        }).catch(error => { if (error !== undo) throw error; });
      }
      // Make only this wait due. Don't advance the cleanup clock or send another wake.
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, next!.id));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
    }
    const runs = await t.runs();
    expect(runs.map(run => run.id)).toEqual([first.id, failed!.id, next!.id]);
    expect(runs[2], runs[2]?.error ?? mode).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await leaseFor(next!.id)).id).toBe(target.id);
    const opens = await t.opens();
    expect(opens).toEqual([{ event: "start", thread: expect.any(String) }, { event: "resume", thread: opens[0]!.thread }]);
    const [before, after] = await t.histories();
    expect(after?.startsWith(before!)).toBe(true);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
    if (waits) expect((await leaseFor(failed!.id)).metadata?.reusableSandboxLeaseSuperseded).toMatchObject({
      supersededByRunId: next!.id, supersededByProviderLeaseId: target.providerLeaseId });
  }, 180_000);

  boxIt.each([["is saved", false], ["is saved only by the hand-over", true]])(
    "keeps the conversation another server holds when its box no longer fits and the newest turn %s", async (_how, unsaved) => {
    const other = await t.otherServer(), first = await firstTurn(other.wakeup);
    if (unsaved) await unsavedTurn(first, other.wakeup);
    const [box] = t.boxes.keys();
    await changeEnvironment();
    await expectSameConversation(first);
    // Nobody comes back to the old box. The ordinary idle expiry stops it, as any other box whose time is over.
    const old = eq(environmentLeases.providerLeaseId, box!);
    await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(old);
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    const [lease] = await t.db.select().from(environmentLeases).where(old).orderBy(desc(environmentLeases.createdAt)).limit(1);
    expect(lease).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }, 280_000);

  /** After a change of settings another server works one turn in a new box, and is gone. The start has first saved the turn before out of
   * the old box: that save is younger than the start, and its note goes along to the new box. */
  async function turnInNewBox(ownSave: "arrives" | "is refused") {
    const other = await t.otherServer(), first = await firstTurn(other.wakeup), [old] = t.boxes.keys();
    let refused = 0;
    if (ownSave === "is refused") t.provider.refuse = transfer => isSave(transfer) && transfer.providerLeaseId !== old && ++refused > 0;
    await changeEnvironment();
    await t.say(WORDS, {}, other.wakeup);
    const run = (await t.drain()).at(-1)!, box = [...t.boxes.keys()].at(-1)!;
    expect(run, run.error ?? "in the new box").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box)).orderBy(desc(environmentLeases.createdAt)).limit(1))[0]!;
    const note = async () => (await lease()).metadata!.nativeHarnessBackup as { sourceProviderLeaseId: string; completedAt: string };
    if (ownSave === "arrives") await expect.poll(async () => (await note()).sourceProviderLeaseId, { timeout: 15_000 }).toBe(box);
    else {
      await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      expect((await note()).sourceProviderLeaseId, "its note is about the old box").toBe(old);
      expect(Date.parse((await note()).completedAt), "and younger than the start").toBeGreaterThanOrEqual(run.startedAt!.getTime());
    }
    const gone = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await gone;
    t.provider.refuse = () => false;
    // The task ends on this server, and the cleanup comes by.
    await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
      .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId, failureReason: "issue_terminal_done" });
    for (let pass = 0; pass < 2; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    return { first, box, lease };
  }
  /** The person writes again, and the agent knows both turns before. */
  async function expectBothTurnsKnown(first: Awaited<ReturnType<typeof firstTurn>>) {
    await t.say("Check May.");
    expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
  }

  boxIt("never destroys a new box with the only copy of its turn when the note it has is of the old box", async () => {
    const { first, box, lease } = await turnInNewBox("is refused");
    expect(t.boxes.has(box), "the box with the only copy is there").toBe(true);
    expect(await lease()).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    await expectBothTurnsKnown(first);
  }, 280_000);

  boxIt.each(["a good save", "a later failed save"])("keeps the omitted home after %s and answers the next message", async mode => {
    const first = await firstTurn();
    const { db, companyId, issueId, pluginWorkerManager } = t;
    const where = eq(environmentLeases.heartbeatRunId, first.id);
    const read = async () => (await db.select().from(environmentLeases).where(where))[0]!;
    await expect.poll(read, { timeout: 15_000 }).toMatchObject({ metadata: { nativeHarnessBackup: expect.any(Object) } });
    const lease = await read();
    const savedAt = (lease.metadata!.nativeHarnessBackup as { completedAt: string }).completedAt;
    const mark = { session: first.nativeSessionId, paths: [{ path: "archive", again: false }], savedAt, since: savedAt,
      until: new Date(Date.parse(savedAt) + 30 * 86_400_000).toISOString() };
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ nativeHomeLeftOut: mark })}::jsonb` }).where(where);
    if (mode === "a later failed save") {
      await unsavedTurn(first);
      t.provider.refuse = isSave;
    }
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, issueId));
    await environmentRuntimeService(db, { pluginWorkerManager }).destroyReusableSandboxLeases({ companyId, issueId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    expect(t.boxes.has(lease.providerLeaseId!)).toBe(true);
    const latest = (await t.runs()).at(-1)!;
    const [stopped] = await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, latest.id));
    expect(stopped).toMatchObject({ providerLeaseId: lease.providerLeaseId, status: "released",
      metadata: { remoteExecutionTermination: { state: "stopped" } } });
    t.provider.refuse = () => false;
    t.provider.reopenRecordedFolder = true;
    await expectSameConversation(first);
    expect((await read()).metadata?.nativeHomeLeftOut).toEqual(mark);
  }, 180_000);

  boxIt("still puts a new box away at the task's end when its own save is good", async () => {
    const { first, box, lease } = await turnInNewBox("arrives");
    expect(t.boxes.has(box)).toBe(false);
    expect(await lease()).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" } } });
    await expectBothTurnsKnown(first);
  }, 280_000);

  // The Runner of the new box starts, but its provider falls while it opens the saved conversation. No turn was sent there.
  boxIt.each(["is still warm", "was put away before"])("puts a new box away at the task's end when its start fell before any turn and the old one %s", async how => {
    await firstTurn();
    if (how === "was put away before") {
      // Its session was saved and closed before the next start, so that save is older than the start.
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.issueId, t.issueId));
      await expect.poll(async () => {
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        return (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId)))[0];
      }, { timeout: 60_000, interval: 1_000 }).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    }
    t.provider.reopenRecordedFolder = true;
    const [old] = t.boxes.keys();
    await changeEnvironment();
    await t.holdNextResume();
    await t.say(WORDS);
    const fallen = (await t.drain()).at(-1)!, box = [...t.boxes.keys()].at(-1)!;
    expect(box, "a box of its own").not.toBe(old);
    expect(fallen, fallen.error ?? "opening").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    expect(await t.heard(WORDS), "no turn was sent").toBe(0);
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box)).orderBy(desc(environmentLeases.createdAt)).limit(1))[0]!;
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    const files = async () => ((await t.runs()).find(run => run.id === fallen.id)!.runnerProfileJson as { remoteWorkspace?: { state?: string } }).remoteWorkspace?.state;
    await expect.poll(async () => {
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      return [await files(), (await lease()).leasePolicy];
    }, { timeout: 90_000, interval: 1_000 }).toEqual(["saved", "reuse_by_environment"]);
    const held = await lease(), note = held.metadata!.nativeHarnessBackup as { sourceProviderLeaseId: string };
    expect(note.sourceProviderLeaseId, "its note is about the old box").toBe(old);
    await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    await runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId, failureReason: "issue_terminal_cancelled" });
    for (let pass = 0; pass < 2; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    expect(t.boxes.has(box), "nothing is only there").toBe(false);
    expect(await lease()).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" } } });
  }, 280_000);

  boxIt("goes on from the newest save when the box of a session another server holds is gone", async () => {
    const other = await t.otherServer(), first = await firstTurn(other.wakeup);
    // As when the task is closed on this server: its boxes go, whichever server holds a session in them.
    expect(await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
      .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).toHaveLength(1);
    expect(t.boxes.size).toBe(0);
    await expectSameConversation(first);
  }, 280_000);

  boxIt("keeps this server's own newest turn when its box no longer fits and only that box holds it", async () => {
    const first = await firstTurn();
    await unsavedTurn(first);
    await changeEnvironment();
    await expectSameConversation(first);
  }, 280_000);

  boxIt("keeps the conversation when the run before was stopped on another server after its result was in", async () => {
    const other = await t.otherServer(), first = await firstTurn(other.wakeup);
    let stopping: Promise<unknown> | undefined;
    t.provider.refuse = async () => {
      const second = (await t.runs())[1];
      const [row] = second ? await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)) : [];
      if (row?.resultId) await (stopping ??= t.heartbeat.cancelRun(second!.id, "Cancelled by a user"));
      return false;
    };
    await t.say("Check May.", {}, other.wakeup);
    expect(stopping, "stopped with its result in").toBeDefined();
    expect((await t.runs())[1]!.status).toBe("cancelled");
    t.provider.refuse = () => false;
    await expectSameConversation(first);
  }, 280_000);

  boxIt("keeps the conversation when the provider ended the turn and this server gave the box of the other one up", async () => {
    t.provider.destroyOnlyStops = true;
    const other = await t.otherServer();
    await t.cutNextTurn();
    const saying = t.say("Check March.", {}, other.wakeup);
    // The other server stands still between the end of its run and the release of the box, with no transaction open.
    const inTransaction = async () => (await t.db.execute<{ pid: number }>(sql`select pid from pg_stat_activity
      where datname = current_database() and pid <> pg_backend_pid() and state <> 'idle'`)).length > 0;
    await expect.poll(async () => {
      if ((await t.runs())[0]?.status !== "cancelled") return false;
      other.child.kill("SIGSTOP");
      if (!await inTransaction()) return true;
      other.child.kill("SIGCONT");
      return false;
    }, { timeout: 60_000, interval: 1 }).toBe(true);
    const [first] = await t.runs();
    expect(first!.resultJson?.cancellation).toMatchObject({ source: "unknown", expected: false });
    expect(await saves(), "the ended turn is saved").toEqual([{ runId: first!.id, status: "current" }]);
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    expect(await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first!.id))).toMatchObject([{
      status: "expired", failureReason: "paperclip_runner_destroy_after_turn", metadata: { remoteExecutionTermination: { state: "stopped" } } }]);
    other.child.kill("SIGCONT");
    await saying;
    // The next run is the server's own; the person's message comes after it.
    const [, next] = await t.drain();
    expect.soft(next, next?.error ?? "the server's own next run").toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    await expectSameConversation(first!);
  }, 280_000);

  /** A first turn that the provider ended by itself, and then the release a server's sweep makes for such a run. */
  async function cutTurnGivenUp() {
    t.provider.destroyOnlyStops = true;
    await t.cutNextTurn();
    await t.say("Check March.");
    await expect.poll(async () => (await t.runs())[0]?.status, { timeout: 60_000 }).toBe("cancelled");
    const [first] = await t.runs();
    await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
      .releaseRunLeases(first!.id, "expired", () => undefined, "destroy");
    return first!;
  }

  boxIt("opens the saved conversation in no other box while the provider cannot confirm the stop", async () => {
    let refused = 0;
    t.provider.destroyRefused = () => ++refused > 0;
    await cutTurnGivenUp();
    expect(refused, "the provider was asked").toBeGreaterThan(0);
    await t.say(WORDS);
    expect((await t.drain()).at(-1)).toMatchObject({ status: "failed", errorCode: "runner_harness_state_mismatch" });
    expect((await t.opens()).map(open => open.event), "opened in its own box only").toEqual(["start"]);
    expect(await t.heard(WORDS)).toBe(0);
  }, 280_000);

  boxIt("keeps the box of a turn that the provider ended when only that box holds the turn", async () => {
    let refused = 0;
    t.provider.refuse = transfer => isSave(transfer) && ++refused > 0;
    const first = await cutTurnGivenUp();
    expect(refused, "the save was refused").toBeGreaterThan(0);
    expect(await saves()).toEqual([]);
    t.provider.refuse = () => false;
    await expectSameConversation(first);
    expect(t.boxes.size, "still the first box").toBe(1);
  }, 280_000);
});
