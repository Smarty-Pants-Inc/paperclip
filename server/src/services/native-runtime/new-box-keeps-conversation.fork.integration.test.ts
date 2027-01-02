// Fork: a start that takes a new box goes on with the same conversation, at whichever try it gets that far. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { asc, desc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { SUPERSEDED_REUSABLE_SANDBOX_KEY } from "../environment-lease-handoff.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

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
    for (const end = Date.now() + ms; Date.now() < end && !await answered();) await serverWorks();
  }
  async function serverWorks() {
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

  // Every save was refused until the idle time was over. The box was stopped then, and its server let the session go: only its disk has
  // the turn. Or the next message comes before that, while the server still holds the session.
  boxIt.each([["goes on from the last saved turn", true, false], ["goes on from the last saved turn while its session is still held", true, true],
    ["answers in a new conversation", false, false]])(
    "never destroys a box that no longer fits with the only copy of the newest turn in it, and %s", async (_how, saved, held) => {
    const refuse = (transfer: { direction: string; to: string }) => transfer.direction === "out" && transfer.to.includes("/failover-backups/");
    if (!saved) t.provider.refuse = refuse;
    await t.say("Check March.");
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    if (saved) {
      await expect.poll(async () => (await saves()).map(row => row.status), { timeout: 15_000 }).toContain("current");
      t.provider.refuse = refuse;
      await t.say("Check May.");
      expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    }
    const [box] = t.boxes.keys(), idle = t.boxes.get(box!)!;
    expect(idle.runners(), "its Runner waits for the next message").toBe(1);
    if (!held) {
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, box!));
      await expect.poll(async () => {
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        return t.running.has(box!);
      }, { timeout: 60_000, interval: 1_000 }).toBe(false);
      await expect.poll(async () => {
        const left = await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
        return left.closed + left.busy + left.failed;
      }, { timeout: 60_000, interval: 1_000 }).toBe(0);
    }
    expect(await saves(), "the newest turn is in no save").toEqual(saved ? [{ runId: first.id, status: "current" }] : []);
    await changeEnvironment();
    await t.say(WORDS);
    await t.drain();
    expect(t.boxes.has(box!), "the box with the only copy is there").toBe(true);
    await untilAnswered(60_000);
    const runs = await t.runs(), last = runs.at(-1)!;
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(await t.heard(WORDS), seen).toBe(1);
    expect.soft(last.nativeSessionId === first.nativeSessionId, seen).toBe(saved);
    expect.soft((await t.turns()).at(-1)!.before, "turns the model already knew").toBe(saved ? 1 : 0);
    // The person has read an answer that the agent does not know any more, and is told so, once. The agent is told as well.
    const answers = await t.db.select().from(issueComments).where(eq(issueComments.createdByRunId, runs[saved ? 1 : 0]!.id));
    const told = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))
      .filter(row => row.authorType === "system" && (row.presentation as { kind?: unknown } | null)?.kind === "system_notice").map(row => row.body);
    expect.soft(told).toEqual([saved
      ? `Your agent goes on without its answer from ${answers[0]!.createdAt.toISOString()}: it couldn’t be saved.`
      : expect.stringContaining("Your saved conversation couldn't be opened, so this answer comes in a new conversation.")]);
    if (saved) expect.soft((await t.model()).at(-1)!.text).toContain("You don't remember your last turn in this conversation");
    // It is stopped and keeps its disk, however often the cleanup comes by.
    for (let i = 0; i < 3; i++) {
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb,
        '{reusableSandboxKeptAfterReplacement,recordedAt}', to_jsonb(${new Date(Date.now() - 6 * 60_000).toISOString()}::text), false)` })
        .where(eq(environmentLeases.providerLeaseId, box!));
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    }
    expect({ runs: t.running.has(box!), there: t.boxes.has(box!) }).toEqual({ runs: false, there: true });
  }, 280_000);

  boxIt("keeps the conversation when the run before was stopped on another server after its result was in", async () => {
    const other = await t.otherServer(), first = await firstTurn(other.wakeup);
    let stopping: Promise<unknown> | undefined;
    t.provider.refuse = async () => {
      const second = (await t.runs())[1];
      const [row] = second ? await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)) : [];
      if (row?.resultId) await (stopping ??= t.heartbeat.cancelRun(second!.id, "Cancelled by a user").catch((error: { details?: { code?: string } }) => {
        // Servers that share their work write such a Stop down for the server that has the run, and say so.
        if (!crossProcessWorkEnabled() || error.details?.code !== "native_stop_pending") throw error;
      }));
      return false;
    };
    await t.say("Check May.", {}, other.wakeup);
    expect(stopping, "stopped with its result in").toBeDefined();
    // There the turn has ended before its server hears of the Stop, and its result stands.
    expect((await t.runs())[1]!.status).toBe(crossProcessWorkEnabled() ? "succeeded" : "cancelled");
    t.provider.refuse = () => false;
    await expectSameConversation(first);
  }, 280_000);

  /** The save of an ended run whose box is given up: which changes to the real rows still let it into another box. */
  async function onlyAFinalStopLetsTheSaveGo(run: Awaited<ReturnType<typeof t.runs>>[number]) {
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
    const { sourceProviderLeaseId, runnerInstanceId, normalizedSessionId, manifestSha256, completedAt } =
      lease!.metadata!.nativeHarnessBackup as Record<string, string>;
    const allowed = async (sha = manifestSha256!) => Boolean(await retiredSourceAuthorizesNativeBackupRestore(t.db, { companyId: t.companyId,
      currentRunId: randomUUID(), normalizedSessionId: normalizedSessionId!, manifestSha256: sha,
      manifest: { sourceProviderLeaseId: sourceProviderLeaseId!, runnerInstanceId: runnerInstanceId!, normalizedSessionId: normalizedSessionId! } }));
    const row = (values: Record<string, unknown>) => t.db.update(environmentLeases).set(values).where(eq(environmentLeases.id, lease!.id));
    expect.soft(await allowed(), "the box as it was given up").toBe(true);
    for (const failureReason of ["lease_fingerprint_mismatch", "lease_expired", "issue_terminal_done", "issue_terminal_cancelled", "pending_cleanup_retry"]) {
      await row({ failureReason });
      expect.soft(await allowed(), failureReason).toBe(true);
    }
    await row({ failureReason: "another reason" });
    expect.soft(await allowed(), "another reason").toBe(false);
    await row({ metadata: { ...lease!.metadata, remoteExecutionTermination:
      remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId, state: "destroyed" }) } });
    expect.soft(await allowed(), "a destroyed box").toBe(true);
    const { remoteExecutionTermination: _receipt, ...unproven } = lease!.metadata!;
    await row({ failureReason: lease!.failureReason, metadata: unproven });
    expect.soft(await allowed(), "a stop without its receipt").toBe(false);
    await row({ metadata: lease!.metadata });
    expect.soft(await allowed(`sha256:${"0".repeat(64)}`), "a save with another checksum").toBe(false);
    const { id: _id, ...ended } = run;
    const [open] = await t.db.insert(heartbeatRuns).values({ ...ended, status: "running", finishedAt: null }).returning();
    expect.soft(await allowed(), "another open run of the session").toBe(false);
    await t.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, open!.id));
    const [work] = await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: run.id, seq: 1_000_000,
      eventType: "turn.started", createdAt: new Date(Date.parse(completedAt!) + 1) }).returning();
    expect.soft(await allowed(), "provider work after the save").toBe(false);
    await t.db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.id, work!.id));
    // The cleanup's own try hides why the box was given up. What keeps a save back before that try is confirmed keeps it back after it.
    const { nativeSessionId: _session, ...trying } = ended;
    const [tries] = await t.db.insert(heartbeatRuns).values({ ...trying, status: "running", finishedAt: null }).returning();
    const kept = (extra: Record<string, unknown>) => ({ metadata: { ...lease!.metadata, ...extra } });
    for (const [what, values] of [
      ["a run that tries the box once more", kept({ reusableSandboxKeptAfterReplacement: { disposition: "retire", triedBy: tries!.id } })],
      ["a restore hold", kept({ workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", runId: run.id } })],
      ["an open shutdown settlement", kept({ legacyShutdownWorkspaceSettlement: { state: "pending" } })],
      ["a box that was never one to use again", { leasePolicy: "ephemeral" }],
    ] as const) {
      await row({ ...values, failureReason: "pending_cleanup_retry" });
      expect.soft(await allowed(), what).toBe(false);
      await row({ failureReason: lease!.failureReason, metadata: lease!.metadata, leasePolicy: lease!.leasePolicy });
    }
    await t.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, tries!.id));
    await row({ failureReason: "pending_cleanup_retry" });
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: { ...run.runnerProfileJson, nativeWorkspaceSync: {
      schema: "paperclip.native-workspace-sync/v3", state: "prepared", leaseId: lease!.id, providerLeaseId: lease!.providerLeaseId, descriptorSha256: "a".repeat(64),
      baselineSha256: "b".repeat(64), workspaceId: randomUUID(), remoteCwd: "/workspace", resourceDisposition: "keep_running" } } }).where(eq(heartbeatRuns.id, run.id));
    expect.soft(await allowed(), "files that were not fetched yet").toBe(false);
    await t.db.update(heartbeatRuns).set({ runnerProfileJson: run.runnerProfileJson }).where(eq(heartbeatRuns.id, run.id));
    expect.soft(await allowed(), "a stop by the cleanup, with nothing left to fetch").toBe(true);
    await row({ failureReason: lease!.failureReason });
    expect.soft(await allowed(), "the box as it was given up, again").toBe(true);
  }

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

  // The run has ended, nothing was done after the save, and the box is claimed for good: so the save may go on elsewhere before the provider confirms the stop.
  boxIt("opens the saved conversation in one other box while the provider cannot confirm the stop, and never again in the first", async () => {
    let refused = 0;
    t.provider.destroyRefused = () => ++refused > 0;
    const first = await cutTurnGivenUp(), [box] = t.boxes.keys();
    expect(refused, "the provider was asked").toBeGreaterThan(0);
    await t.say(WORDS);
    expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    // The provider can't put the first box away, so only this makes the rule safe: nothing works in it any more.
    expect(t.boxes.get(box!)!.runners(), "no Runner lives in the first box").toBe(0);
    await t.say("And May.");
    expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    const opens = await t.opens();
    expect(opens.slice(1), "always the same conversation").toEqual(opens.slice(1).map(() => ({ event: "resume", thread: opens[0]!.thread })));
    expect(await t.heard(WORDS)).toBe(1);
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId)).orderBy(asc(environmentLeases.createdAt));
    expect(leases.filter(lease => lease.providerLeaseId === box).map(lease => lease.heartbeatRunId), "no later run gets the first box").toEqual([first.id]);
    expect(leases.find(lease => lease.providerLeaseId === box)!.metadata).toHaveProperty(SUPERSEDED_REUSABLE_SANDBOX_KEY);
    expect(new Set(leases.map(lease => lease.providerLeaseId)).size, "one other box").toBe(2);
  }, 280_000);

  /** The provider refuses the first order to put a box away, for each box. The server's own next pass is its second try. */
  function firstOrderRefused() {
    const asked = new Map<string, number>();
    t.provider.destroyOnlyStops = true;
    t.provider.before = async (method, box) => {
      if (method !== "environmentDestroyLease") return;
      asked.set(box!, (asked.get(box!) ?? 0) + 1);
      if (asked.get(box!) === 1) throw new Error("destroy refused");
    };
    return asked;
  }
  const leaseOf = async (box: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box))
    .orderBy(desc(environmentLeases.createdAt)).limit(1))[0]!;
  /** The wait before the second try is over, and the server's own pass makes it. */
  async function secondTry(...boxes: string[]) {
    for (const box of boxes) await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb` })
      .where(eq(environmentLeases.providerLeaseId, box));
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    for (const box of boxes) expect(await leaseOf(box), "the second try is confirmed").toMatchObject({ status: "expired", cleanupStatus: "success",
      failureReason: "pending_cleanup_retry", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }

  boxIt("keeps the conversation when the provider refused to put its box away and the server's second try stopped it", async () => {
    const asked = firstOrderRefused(), first = await cutTurnGivenUp(), [box] = t.boxes.keys();
    expect(await leaseOf(box!), "the first order was refused").toMatchObject({ status: "pending_cleanup", failureReason: "paperclip_runner_destroy_after_turn" });
    await secondTry(box!);
    expect(asked.get(box!)).toBe(2);
    await onlyAFinalStopLetsTheSaveGo(first);
    await expectSameConversation(first);
  }, 280_000);

  // A change of the settings ends no box by itself: a task's old box is put away when a start in its folder finds that it no longer fits.
  boxIt.each([["each in its own folder", false, false], ["each in its own folder, and no start gets a new box before the second try", false, true],
    ["both in one folder", true, false]])(
    "keeps the conversations of two tasks after the settings changed and the first order for every box was refused: %s", async (_how, oneFolder, noNewBox) => {
    const answered = async (task: string, words: string) => {
      t.workOn(task);
      await t.say(words);
      const last = (await t.drain()).at(-1)!;
      expect(last.status, `${words}: ${last.error}`).toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, last.id)))
        .map(row => row.status), { timeout: 60_000 }).toEqual(["current"]);
      return last;
    };
    const first = await answered(t.issueId, "Check March."), other = randomUUID();
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Another matter", status: "in_progress", priority: "medium",
      assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner, ...(oneFolder ? { projectId: task!.projectId,
        executionWorkspaceId: task!.executionWorkspaceId, executionWorkspacePreference: "reuse_existing",
        executionWorkspaceSettings: task!.executionWorkspaceSettings } : {}) });
    const idle = () => closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await idle();
    const second = await answered(other, "Another matter.");
    await idle();
    const old = [...t.boxes.keys()];
    expect(old).toHaveLength(oneFolder ? 1 : 2);

    const asked = firstOrderRefused();
    await changeEnvironment();
    const WORDS_OF_OTHER = "And the other matter too.";
    if (noNewBox) {
      t.provider.create = () => true;
      for (const [id, words] of [[t.issueId, WORDS], [other, WORDS_OF_OTHER]] as const) { t.workOn(id); await t.say(words); await t.drain(); }
      expect(await t.heard(WORDS) + await t.heard(WORDS_OF_OTHER), "no start got a box").toBe(0);
      await secondTry(...old);
      t.provider.create = undefined;
      // One more message to each task.
      for (const id of [t.issueId, other]) { t.workOn(id); await t.say("Are you there?"); await t.drain(); await idle(); }
    } else {
      await answered(t.issueId, WORDS);
      process.stdout.write(`ORDERS ${JSON.stringify([...asked.values()])} of ${old.length} old boxes\n`);
      await secondTry(...asked.keys());
      // One of the two at a time: the server has let the first task's session go.
      await idle();
      t.workOn(other);
      await t.say(WORDS_OF_OTHER);
    }
    for (const end = Date.now() + 120_000; Date.now() < end && !(await t.heard(WORDS) && await t.heard(WORDS_OF_OTHER));) await serverWorks();
    await t.drain();
    const turns = await t.turns(), runs = await t.runs();
    const seen = runs.map(run => `${run.issueId === other ? "other" : "first"} ${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`SETTINGS ${_how}: ${JSON.stringify(turns.map(({ thread, before }) => ({ thread, before })))}\n${seen}\n`);
    for (const [run, words, title] of [[first, WORDS, "the first task"], [second, WORDS_OF_OTHER, "the other task"]] as const) {
      expect.soft(await t.heard(words), `${title} is heard once\n${seen}`).toBe(1);
      expect.soft(runs.filter(row => row.issueId === run.issueId).at(-1)!.nativeSessionId, `${title}\n${seen}`).toBe(run.nativeSessionId);
      expect.soft(turns.find(turn => turn.text!.includes(words))?.before, `${title} knows the turn before`).toBe(1);
    }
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
