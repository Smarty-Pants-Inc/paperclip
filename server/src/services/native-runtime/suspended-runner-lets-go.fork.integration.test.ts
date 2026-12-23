// Fork: a server closes a warm conversation while its Runner is slow to answer. The Runner confirms its last events after the time
// the close has for them, then suspends well and ends. That used to fail the close for good: the last turn stayed unsaved, and
// whoever wrote next waited for a session nobody could hand over. The late answer counts: the close saves the turn and succeeds.
// Real queue, worker, PostgreSQL, executor and Runner. The sandbox provider and the model are stand-ins.
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, environments, heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { closeWarmNativeSessionsForEnvironment, idleWarmNativeSessionOwners } from "./native-session-executor.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a warm conversation whose Runner confirms its last events late in the close", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>), frozen: number | undefined;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // Servers that overlap hear each other, as in a deployment.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  afterEach(async () => {
    wakeRunner();
    await stopSignals?.();
    stopSignals = undefined;
    await t?.close();
  });

  const box = () => [...t.boxes.values()].at(-1)!;
  const wakeRunner = () => { if (frozen) try { process.kill(frozen, "SIGCONT"); } catch { /* already gone */ } frozen = undefined; };
  async function firstTurn(wakeup?: Parameters<typeof t.say>[2]) {
    await t.say("Check March.", {}, wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    return first!;
  }
  /** How many commands this conversation's server has written down for its Runner. */
  const commands = async () => (await t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.issueId, t.issueId), sql`${nativeRunnerCheckpoints.part} like 'command:%'`))).length;
  let asked = 0;
  async function freezeRunner() {
    asked = await commands();
    const files = box().outside("/box"), marker = (await readdir(files, { recursive: true })).find(name => name.endsWith("/runner-process.identity"));
    frozen = Number((await readFile(join(files, marker!), "utf8")).split("\n")[1]);
    process.kill(frozen, "SIGSTOP");
  }
  /** The server has given up on the Runner's last events and asked it to suspend: its journal says so. Then the Runner answers. */
  async function answerOnceAskedToSuspend(before = () => {}) {
    // The first command after the freeze asks for the last events, the second to suspend.
    await expect.poll(async () => await commands() - asked, { timeout: 90_000, interval: 50 }).toBeGreaterThanOrEqual(2);
    before();
    wakeRunner();
  }
  /** The server does its own work until the words were heard; the waits it has written down itself are over. */
  async function answered(seconds: number) {
    const end = Date.now() + seconds * 1_000;
    while (Date.now() < end && await t.heard(WORDS) === 0) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.drain();
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    const seen = JSON.stringify({ runs: (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error ?? ""}`), opens: await t.opens() }, null, 1);
    process.stdout.write(`SEEN ${seen}\n`);
    expect(await t.heard(WORDS), seen).toBe(1);
    const failed = await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")));
    expect(failed, "no close failed").toEqual([]);
    expect(box().runners(), "one Runner in the sandbox").toBeLessThanOrEqual(1);
    // The same conversation, with the turn before: nothing of it was lost, and nothing was said twice.
    expect((await t.turns()).map(turn => turn.before)).toEqual(Array.from(await t.turns(), (_, turn) => turn));
    return (await t.runs()).at(-1)!;
  }

  boxIt("is closed and saved by its own server, and the next message is answered in it", async () => {
    const first = await firstTurn();
    await freezeRunner();
    const closing = closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await answerOnceAskedToSuspend();
    const closed = await closing;
    process.stdout.write(`CLOSE ${JSON.stringify(closed)}\n`);
    expect(box().runners()).toBe(0);
    expect(closed).toMatchObject({ closed: 1, failed: 0 });
    expect(idleWarmNativeSessionOwners()).toEqual([]);
    await t.say(WORDS);
    expect(await answered(60)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.runs()).toHaveLength(2);
  }, 300_000);

  // The provider refuses every save of the second turn until the server has asked the Runner to suspend.
  boxIt("keeps a last turn that only this close saved, also when the sandbox is lost afterwards", async () => {
    const first = await firstTurn();
    let refused = 0;
    t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
    await t.say("Check May.");
    expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    await expect.poll(() => refused, { timeout: 30_000 }).toBeGreaterThan(0);
    await freezeRunner();
    const closing = closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await answerOnceAskedToSuspend(() => { t.provider.refuse = () => false; });
    expect(await closing).toMatchObject({ closed: 1, failed: 0 });
    const lost = [...t.boxes.keys()];
    t.provider.resume = () => "expired";
    await t.say(WORDS);
    expect(await answered(90)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(lost).not.toContain([...t.boxes.keys()].at(-1));
    expect(await t.turns()).toHaveLength(3);
  }, 300_000);

  boxIt("is handed over to a run that waits on another server", async () => {
    const other = await t.otherServer();
    const first = await firstTurn(other.wakeup);
    await freezeRunner();
    await t.say(WORDS);
    const asked = answerOnceAskedToSuspend();
    const [last] = await Promise.all([answered(90), asked]);
    expect(last).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.runs()).toHaveLength(2);
  }, 300_000);

  // Last in this file: its refused closes stand in the company that these cases share.
  // The settings of the environment change after a close that failed with the last turn in no save. The next message gets another
  // sandbox. The one with the only copy is stopped and keeps its disk, whether its server still held the session or had let it go.
  boxIt("never loses the sandbox with the only copy of the last turn when the settings change after a failed close", async () => {
    const first = await firstTurn(), [lost] = t.boxes.keys();
    let refused = 0;
    t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === lost && direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
    await t.say("Check May.");
    expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    await expect.poll(() => refused, { timeout: 30_000 }).toBeGreaterThan(0);
    await freezeRunner();
    const closing = closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await answerOnceAskedToSuspend();
    process.stdout.write(`CLOSE ${JSON.stringify(await closing)} HELD ${JSON.stringify(idleWarmNativeSessionOwners())}\n`);
    expect((await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.runId), "only the first turn is saved").toEqual([first.id]);
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    await t.say(WORDS);
    for (const end = Date.now() + 90_000; Date.now() < end && await t.heard(WORDS) === 0;) {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.drain();
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    const runs = await t.drain(), last = runs.at(-1)!, turns = await t.turns();
    const seen = `${runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error ?? ""}`).join("\n")}\nbefore ${turns.map(turn => turn.before)}`;
    process.stdout.write(`SEEN ${seen}\n`);
    expect.soft(t.boxes.has(lost!), "the sandbox with the only copy is there").toBe(true);
    expect.soft(last, seen).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect.soft(await t.heard(WORDS), seen).toBe(1);
    expect.soft(turns.at(-1)!.before, "goes on from the last saved turn").toBe(1);
    for (let i = 0; i < 3; i++) {
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb,
        '{reusableSandboxKeptAfterReplacement,recordedAt}', to_jsonb(${new Date(Date.now() - 6 * 60_000).toISOString()}::text), false)` })
        .where(eq(environmentLeases.providerLeaseId, lost!));
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    }
    expect({ runs: t.running.has(lost!), there: t.boxes.has(lost!) }).toEqual({ runs: false, there: true });
  }, 300_000);
});
