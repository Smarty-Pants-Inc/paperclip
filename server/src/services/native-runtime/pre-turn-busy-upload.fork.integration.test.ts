// Fork: a file transfer the sandbox provider refuses before a turn never costs the conversation, and a person's
// message reaches the model once. Real queue, worker, PostgreSQL, executor and Runner. The provider is a stand-in at
// its plug-in's RPC edge: it refuses exactly the named transfer, in the plug-in's own words, which carry no status.
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import { warmIdleCloseRetryTiming } from "./native-session-executor.js";

const WORDS = "Check April too.";
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a transfer the sandbox provider refuses before a turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const idleRetryMs = warmIdleCloseRetryTiming.retryMs;
  let t: Task;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { warmIdleCloseRetryTiming.retryMs = idleRetryMs; await t?.close(); });

  /** One finished turn, its session held warm and its conversation saved. */
  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    return first!;
  }

  /** The conversation went on: same session, the model knew the first turn, and heard the person once. */
  async function expectSameConversation(first: Awaited<ReturnType<typeof firstTurn>>) {
    const runs = await t.runs(), last = runs.at(-1)!, [opened] = await t.opens();
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`CONVERSATION before=${first.nativeSessionId} after=${last.nativeSessionId} heard=${await t.heard(WORDS)}`
      + ` opens=${JSON.stringify(await t.opens())}\n${seen}\n`);
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(last.contextSnapshot?.forceFreshSession, seen).not.toBe(true);
    expect.soft(await t.opens(), seen).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }

  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass() {
    const last = (await t.runs()).at(-1)!, later = new Date(Date.now() + 60 * 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    return (await t.drain()).at(-1)!;
  }

  boxIt("keeps the conversation when the download that puts the warm session away is refused, and its next try hangs", async () => {
    const first = await firstTurn();
    let answer!: () => void, hanging = false, saves = 0;
    const answered = new Promise<void>(resolve => { answer = resolve; });
    // Refused as the next start retires the session, and again as the box is let go. The idle owner's own retry then
    // gets no answer at all, as while the provider shuts an address out.
    warmIdleCloseRetryTiming.retryMs = 50;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "out" || !to.includes("/failover-backups/")) return false;
      if (++saves > 2) { hanging = true; await answered; }
      return true;
    };
    try {
      await t.say(WORDS, { refreshTools: true });
      await t.drain();
      // The retry is recorded once the failed start has let its box go.
      await expect.poll(async () => (await t.runs()).length, { timeout: 20_000 }).toBe(3);
      const [, refused, retry] = await t.runs();
      expect(refused).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId,
        resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
      expect(refused!.error).toContain("Boat signed download failed: the transfer was refused");
      expect(retry).toMatchObject({ status: "scheduled_retry", retryOfRunId: refused!.id });
      await expect.poll(() => hanging, { timeout: 20_000 }).toBe(true);
      // The box is held for that save at most this long. Then it is stopped with its files kept, and the retry gets another.
      const since = new Date(Date.now() - WARM_CLOSE_HOLD_MS).toISOString();
      await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{warmCloseOwed,since}', to_jsonb(${since}::text))` })
        .where(sql`${environmentLeases.issueId} = ${t.issueId} and ${environmentLeases.metadata} ? 'warmCloseOwed'`);
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      expect(await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 })).toMatchObject({ destroyed: 1 });
      await t.heartbeat.promoteDueScheduledRetries();
      const retried = t.drain();
      await expect.poll(async () => (await t.runs())[2]!.runtimeMode, { timeout: 20_000 }).toBe("native");
      answer();
      await retried;
    } finally { answer(); }
    expect(t.boxes.size).toBe(2);
    await expectSameConversation(first);
  }, 120_000);

  boxIt("keeps the conversation when the upload at the start is refused twice in a row", async () => {
    const first = await firstTurn();
    let refusals = 0;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && ++refusals <= 2;
    await t.say(WORDS, { refreshTools: true });
    let last = (await t.drain()).at(-1)!;
    expect(last).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId, sessionIdAfter: null });
    expect(last.error).toContain("Boat signed upload failed: the transfer was refused");
    expect(await t.heard(WORDS), "no turn began").toBe(0);
    for (let n = 0; n < 6 && last.status !== "succeeded"; n++) last = await pass();
    expect.soft(refusals).toBeGreaterThanOrEqual(2);
    await expectSameConversation(first);
  }, 180_000);
});
