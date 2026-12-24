// Fork: a server closes a warm conversation while its Runner is slow to answer. The Runner's last events are not confirmed in time,
// so the close counts as failed; then the Runner suspends well and ends. Every later close gave that first failure back, and the
// server kept the conversation although its own look into the sandbox had proven the end: whoever wrote next waited for nothing.
// Real queue, worker, PostgreSQL, executor and Runner. The sandbox provider and the model are stand-ins.
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { closeWarmNativeSessionsForEnvironment, idleWarmNativeSessionOwners } from "./native-session-executor.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a warm conversation whose Runner suspended after its close had failed", () => {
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
  async function answerOnceAskedToSuspend() {
    // The first command after the freeze asks for the last events, the second to suspend.
    await expect.poll(async () => await commands() - asked, { timeout: 90_000, interval: 50 }).toBeGreaterThanOrEqual(2);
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
    // The order this file is about: the close failed, and the Runner had suspended.
    const failed = await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")));
    expect(failed.length, "the close failed first").toBeGreaterThan(0);
    expect(box().runners(), "one Runner in the sandbox").toBeLessThanOrEqual(1);
    // The same conversation, with the turn before: nothing of it was lost, and nothing was said twice.
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    return (await t.runs()).at(-1)!;
  }

  boxIt("is let go at once by its own server, and the next message is answered in it", async () => {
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

  boxIt("goes on from its newest save when the sandbox is lost after it was let go", async () => {
    const first = await firstTurn();
    await freezeRunner();
    const closing = closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await answerOnceAskedToSuspend();
    expect(await closing).toMatchObject({ closed: 1, failed: 0 });
    const lost = [...t.boxes.keys()];
    t.provider.resume = () => "expired";
    await t.say(WORDS);
    expect(await answered(90)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(lost).not.toContain([...t.boxes.keys()].at(-1));
  }, 300_000);

  boxIt("is let go at once for a run that waits on another server", async () => {
    const other = await t.otherServer();
    const first = await firstTurn(other.wakeup);
    await freezeRunner();
    await t.say(WORDS);
    const asked = answerOnceAskedToSuspend();
    const [last] = await Promise.all([answered(90), asked]);
    expect(last).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.runs()).toHaveLength(2);
  }, 300_000);
});
