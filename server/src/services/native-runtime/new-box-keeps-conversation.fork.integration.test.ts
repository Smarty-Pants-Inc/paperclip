// Fork: a start that takes a new box goes on with the same conversation, at whichever try it gets that far. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
import { desc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, environments, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { warmHolderStartWait } from "./warm-holder-request.fork.js";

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
  const startWait = warmHolderStartWait.ms;
  afterEach(async () => { warmHolderStartWait.ms = startWait; await stopSignals?.(); await t?.close(); });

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

  boxIt.each([["is saved", false, true], ["is saved only by the hand-over", true, true],
    ["is saved only by a hand-over after the start went on", true, false]])(
    "keeps the conversation another server holds when its box no longer fits and the newest turn %s", async (_how, unsaved, inTime) => {
    if (!inTime) warmHolderStartWait.ms = 0;
    const other = await t.otherServer(), first = await firstTurn(other.wakeup);
    if (unsaved) await unsavedTurn(first, other.wakeup);
    const [box] = t.boxes.keys();
    await changeEnvironment();
    await expectSameConversation(first);
    const old = eq(environmentLeases.providerLeaseId, box!);
    if (inTime) {
      // The other server had saved the session and said so before this start chose its box: the old box goes then, as this
      // server's own does. Its newest turn is in the new box (above).
      expect((await t.db.select().from(environmentLeases).where(old).orderBy(desc(environmentLeases.createdAt)).limit(1))[0])
        .toMatchObject({ status: "expired", failureReason: "lease_fingerprint_mismatch", metadata: { remoteExecutionTermination: { state: "destroyed" } } });
      expect([...t.boxes.keys()]).not.toContain(box);
      return;
    }
    // Nobody comes back to the old box. The ordinary idle expiry stops it, as any other box whose time is over.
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
});
