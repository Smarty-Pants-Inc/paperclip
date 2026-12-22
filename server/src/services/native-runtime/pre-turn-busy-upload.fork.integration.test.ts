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
import { FRESH_CONTINUATION_SAVED_WORK_BOUND_MS } from "../fresh-continuation-fallback.js";
import { warmIdleCloseRetryTiming } from "./native-session-executor.js";

const WORDS = "Check April too.";
/** How long the provider's edge holds a transfer before it answers that the provider's own server cannot be reached. */
const UNREACHABLE_MS = 19_700;
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a transfer the sandbox provider refuses before a turn", () => {
  const idleRetryMs = warmIdleCloseRetryTiming.retryMs;
  let t: Task;
  // The server runs teardown hooks in order. Close the warm owner while its database is still open.
  afterEach(async () => { warmIdleCloseRetryTiming.retryMs = idleRetryMs; await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  /** One finished turn, its session held warm and its conversation saved. */
  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    return first!;
  }

  /** The conversation went on: same session, the model knew every turn before, and heard the person once. */
  async function expectSameConversation(first: Awaited<ReturnType<typeof firstTurn>>, known = [0, 1]) {
    const runs = await t.runs(), last = runs.at(-1)!, [opened] = await t.opens();
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n");
    process.stdout.write(`CONVERSATION before=${first.nativeSessionId} after=${last.nativeSessionId} heard=${await t.heard(WORDS)}`
      + ` opens=${JSON.stringify(await t.opens())}\n${seen}\n`);
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft(last.contextSnapshot?.forceFreshSession, seen).not.toBe(true);
    expect.soft(await t.opens(), seen).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual(known);
    expect(await t.heard(WORDS)).toBe(1);
  }

  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass() {
    const last = (await t.runs()).at(-1)!;
    // A pass can observe a save still running and set the next check relative
    // to its supplied clock. Advance to that deadline, not the previous pass.
    const checks = (await t.holds()).map(h => {
      const check = h.evidence.freshContinuationCheck as { nextCheckAt?: number; firstPendingAt?: number } | undefined;
      return Math.max(check?.nextCheckAt ?? 0, (check?.firstPendingAt ?? 0) + FRESH_CONTINUATION_SAVED_WORK_BOUND_MS);
    });
    const later = new Date(Math.max(Date.now() + 60 * 60_000, ...checks) + 1);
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
    let answer!: () => void, hanging = false, savesAfterFailure = 0;
    const answered = new Promise<void>(resolve => { answer = resolve; });
    // Refuse every save in this start, and again as the box is let go. The idle owner's own retry then hangs.
    warmIdleCloseRetryTiming.retryMs = 50;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction !== "out" || !to.includes("/failover-backups/")) return false;
      if ((await t.runs())[1]!.status === "failed" && ++savesAfterFailure > 1) { hanging = true; await answered; }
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
  }, 240_000);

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

  async function unsavedWarmTurn() {
    const first = await firstTurn();
    // The second turn is the conversation's newest, and its save is refused: only its own box holds it.
    const isSave = ({ direction, to }: { direction: string; to: string }) => direction === "out" && to.includes("/failover-backups/");
    let unsaved = 0;
    t.provider.refuse = transfer => isSave(transfer) && ++unsaved > 0;
    await t.say("Check May.");
    const second = (await t.drain()).at(-1)!;
    expect(second).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    await expect.poll(() => unsaved, { timeout: 15_000 }).toBeGreaterThan(0);
    const saves = () => t.db.select({ runId: nativeHarnessBackups.runId, status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId));
    expect(await saves(), "only the first turn is saved").toEqual([{ runId: first.id, status: "current" }]);
    const [box] = t.boxes.keys();
    // The server's periodic pass comes before the idle owner tries to save again, as it may at any refusal.
    warmIdleCloseRetryTiming.retryMs = 10 * 60_000;
    return { first, second, box, isSave };
  }

  boxIt.each(["expired", "refused"] as const)("does not replace a marked box using an older save when resume is %s", async mode => {
    const { box, second } = await unsavedWarmTurn();
    await t.say(WORDS, { refreshTools: true });
    const refused = (await t.drain())[2]!;
    expect(refused).toMatchObject({ status: "failed", resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    // Even after the bounded warm hold, the stopped disk is the only copy.
    const since = new Date(Date.now() - WARM_CLOSE_HOLD_MS).toISOString();
    const [marked] = await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      '{warmCloseOwed,since}', to_jsonb(${since}::text))` }).where(eq(environmentLeases.heartbeatRunId, refused.id)).returning();
    expect(marked?.metadata?.replaceBeforeReuse).toMatchObject({ predecessorRunId: second.id });
    expect(marked?.metadata?.nativeHarnessBackup).toBeDefined();
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    let calls = 0;
    t.provider.resume = () => { calls++; return mode; };
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 60 * 60_000));
    await t.drain();
    expect(calls).toBeGreaterThan(0);
    expect([...t.boxes.keys()]).toEqual([box]);
    expect(await t.heard(WORDS)).toBe(0);
  }, 120_000);

  boxIt.each([
    ["refused at once", 1, 0], ["refused at once", 2, 0], ["refused at once", 6, 0],
    ["held for twenty seconds and then refused", 1, UNREACHABLE_MS], ["held for twenty seconds and then refused", 2, UNREACHABLE_MS],
  ])("keeps a newest turn that was never saved when the download that puts its session away is %s, %i time(s)", async (_how, times, heldMs) => {
    const { first, box, isSave } = await unsavedWarmTurn();
    let refusals = 0;
    t.provider.refuse = async transfer => {
      if (!isSave(transfer) || ++refusals > times) return false;
      await new Promise(resolve => setTimeout(resolve, heldMs));
      return true;
    };
    await t.say(WORDS, { refreshTools: true });
    await t.drain();
    const opening = (await t.runs())[2]!;
    if (opening.status !== "succeeded") {
      expect(opening).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId,
        resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
      await expect.poll(async () => {
        // The early orphan sweep must not stop the owner's only copy. Let each
        // recorded release retry become due without waiting out its backoff.
        await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
        await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
          '{releaseDeferral,retryAt}', to_jsonb(now() - interval '1 second'))` })
          .where(sql`${environmentLeases.heartbeatRunId} = ${opening.id} and ${environmentLeases.status} = 'active'
            and ${environmentLeases.metadata} ? 'warmCloseOwed' and ${environmentLeases.metadata} ? 'releaseDeferral'`);
        return (await pass()).status;
      }, { timeout: 60_000, interval: 500 }).toBe("succeeded");
    }
    expect(refusals).toBeGreaterThanOrEqual(times);
    expect(t.boxes.has(box!), "the box with the unsaved turn is still there").toBe(true);
    await expectSameConversation(first, [0, 1, 2]);
  }, 400_000);

  boxIt("keeps the conversation when the files of the next start come late and it waits for them", async () => {
    const first = await firstTurn();
    let late = 0;
    t.provider.refuse = async ({ direction, to }) => {
      if (direction === "in" && to.includes("/sessions/") && ++late === 1) await new Promise(resolve => setTimeout(resolve, UNREACHABLE_MS));
      return false;
    };
    await t.say(WORDS, { refreshTools: true });
    await t.drain();
    expect(late).toBeGreaterThan(0);
    await expectSameConversation(first);
  }, 120_000);

  boxIt("keeps the conversation when the next start's Runner never signs in", async () => {
    const first = await firstTurn();
    let dialled = 0;
    t.provider.answers = () => { dialled++; return false; };
    await t.say(WORDS, { refreshTools: true });
    // The start gives up at the product's own sign-in deadline, two minutes.
    let last = (await t.drain()).at(-1)!;
    expect(last).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId, errorCode: "runner_ingress_startup_failed" });
    expect(dialled).toBeGreaterThan(0);
    expect(await t.heard(WORDS), "no turn began").toBe(0);
    t.provider.answers = () => true;
    for (let n = 0; n < 6 && last.status !== "succeeded"; n++) last = await pass();
    await expectSameConversation(first);
  }, 300_000);
});
