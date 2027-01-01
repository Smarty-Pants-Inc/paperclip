// Fork: another server is cut off while it starts a run for a person's message. This server tries that run once more, in the same
// conversation, and the message has its answer. When that start falls too, a new run goes on from the last save. The interruption
// had blocked the task: that block has its receipt, so it isn't taken for somebody's decision, and the task doesn't stand still.
// Real queue, worker, PostgreSQL, object store, executor, Runner and recovery passes; the other server is a process of its own.
// Only the provider and the model are stand-ins.
import { eq, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a start that was cut off", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, alone: undefined | (() => Promise<void>);
  afterEach(async () => { await alone?.(); alone = undefined; await t?.close(); });

  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;

  /** No run is left to do. Servers that share their work start one a moment after it was asked for. */
  const ended = () => expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 60_000 }).toBe(0);

  /** One answered message. The next one goes to another server, which ends while it brings its files into the sandbox. */
  async function cutOff(shared: boolean) {
    // The stand-in doesn't join the others here: shareWork does, and it can leave the work to them.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    let takesWork = true;
    if (shared) alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat, () => takesWork);
    await t.say("Check March.");
    await ended();
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    const other = await t.otherServer();
    let cut = false;
    takesWork = false;
    t.provider.refuse = ({ direction }) => { if (direction === "in" && !cut) { cut = true; other.child.kill("SIGKILL"); } return false; };
    void t.say(WORDS, { refreshTools: true }, other.wakeup).catch(() => undefined);
    await expect.poll(() => cut, { timeout: 60_000, message: "the start was cut off during an upload" }).toBe(true);
    takesWork = true;
  }

  /** The server notices the end of the other one and tries the same run once more, until `done`. */
  const secondTry = (done: () => Promise<boolean>) => expect.poll(async () => {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${(await t.runs()).at(-1)!.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    return done();
  }, { timeout: 120_000, interval: 250 }).toBe(true);

  /** That start gets no files into the sandbox either, and is given up. That blocks the task, with the receipt for it. */
  async function giveUp() {
    t.provider.refuse = ({ direction }) => direction === "in";
    await secondTry(async () => (await task()).status === "blocked");
    t.provider.refuse = () => false;
    await settleUnrecoverableExecutions(t.db, new Date());
    expect((await t.holds()).map(hold => [hold.cause, hold.status, Boolean(hold.evidence.nativeFailureBlock)])).toEqual([
      ["native_session_interrupted", "cancelled", false], ["native_session_retry_exhausted", "resolved", true]]);
  }
  /** The server's other passes, also an hour from now. */
  async function pass() {
    for (const now of [new Date(), new Date(Date.now() + 60 * 60_000)]) {
      await settleUnrecoverableExecutions(t.db, now);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(now);
      await ended();
    }
  }

  const servers = [["alone", false], ["beside others", true]] as const;
  boxIt.each(servers)("is tried once more as the same run and answers the message once, the server %s", async (_how, shared) => {
    await cutOff(shared);
    await secondTry(async () => (await t.runs()).at(-1)!.status === "succeeded");
    for (let again = 0; again < 3; again++) await pass();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    const [start, ...later] = await t.opens();
    expect(later, "the same conversation").toEqual([{ event: "resume", thread: start!.thread }]);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await task()).status).not.toBe("blocked");
  }, 280_000);

  boxIt.each(servers)("goes on from the last save when that try falls too, and answers the message once, the server %s", async (_how, shared) => {
    await cutOff(shared);
    await giveUp();
    for (let again = 0; again < 3; again++) await pass();
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect((await task()).status).not.toBe("blocked");
  }, 280_000);

  boxIt("control: waits when a person blocked the task again in the meantime", async () => {
    await cutOff(false);
    await giveUp();
    for (const status of ["todo", "blocked"] as const) await issueService(t.db).update(t.issueId, { status, actorUserId: t.owner });
    for (let again = 0; again < 3; again++) await pass();
    expect((await task()).status).toBe("blocked");
    expect(await t.heard(WORDS)).toBe(0);
  }, 280_000);
});
