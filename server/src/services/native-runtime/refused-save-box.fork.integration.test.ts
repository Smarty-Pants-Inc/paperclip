// Fork: a box whose finished turn could not be saved is not given to the next message. The owner's own retry of that
// save may come at any moment of the next start; whichever comes first, a person's message reaches the model once.
// Real queue, worker, PostgreSQL, executor and Runner; the sandbox provider is a stand-in at its plug-in's RPC edge.
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { warmIdleCloseRetryTiming, warmNativeSessionHeldOnSandbox } from "./native-session-executor.js";

const WORDS = "Check April too.";
/** A delay no other timer has: the owner's retry is caught by it and fired by the test. */
const MARKED_MS = 3_600_123;

describeEmbeddedPostgres("a box whose finished turn could not be saved", () => {
  const retryMs = warmIdleCloseRetryTiming.retryMs;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const retries: Array<() => void> = [];
  afterEach(async () => { warmIdleCloseRetryTiming.retryMs = retryMs; globalThis.setTimeout = real; retries.length = 0; await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });

  const real = globalThis.setTimeout;
  function catchRetries() {
    warmIdleCloseRetryTiming.retryMs = MARKED_MS;
    const caught = ((work: (...args: unknown[]) => void, ms?: number, ...args: unknown[]) => {
      if (ms === MARKED_MS) retries.push(() => work(...args));
      return real(work, ms, ...args);
    }) as typeof setTimeout;
    // `promisify(setTimeout)` keeps its own form.
    globalThis.setTimeout = Object.defineProperties(caught, Object.getOwnPropertyDescriptors(real) as PropertyDescriptorMap);
  }

  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass() {
    const last = (await t.runs()).at(-1)!, later = new Date(Date.now() + 60 * 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, last.id));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    return (await t.drain()).at(-1)!;
  }

  boxIt.each(["does not come", "comes before the next message", "comes once the next message has its run",
    "comes before the next message, and the provider works again"] as const)("puts the next message to the model once when the owner's retry %s", async retry => {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    const [box] = t.boxes.keys();
    t.provider.refuse = tr => tr.providerLeaseId === box && tr.direction === "out";
    catchRetries();
    await t.say("The second turn, never saved.");
    const second = (await t.drain()).at(-1)!;
    // The server tries the save of the run's files again a few times. Then the run ends and lets its box go. The save of
    // the conversation, refused then, is owed: its retry waits.
    for (let i = 0; i < 5 && !retries.length; i++) await pass();
    expect(retries.length, "the refused save is owed").toBeGreaterThan(0);
    let fired = false;
    const fire = () => { fired = true; retries[0]!(); };
    if (retry.startsWith("comes before")) {
      const held = () => warmNativeSessionHeldOnSandbox({ environmentId: t.environmentId, providerLeaseId: box!, ownerRunId: second.id });
      expect(held()).toBe(true);
      fire();
      await expect.poll(held, { timeout: 20_000 }).toBe(false);
      if (retry.endsWith("works again")) t.provider.refuse = () => false;
    }
    await t.say(WORDS, { refreshTools: true });
    if (retry === "comes once the next message has its run") {
      // The wake may still be queued. Give it the same dispatch pass as drain(), without waiting for the turn to finish.
      await t.heartbeat.resumeQueuedRuns();
      await expect.poll(async () => (await t.runs()).some(run => run.id !== second.id && run.status === "running"), { timeout: 20_000, interval: 5 }).toBe(true);
      fire();
    }
    for (let i = 0; i < 9 && (await t.drain()).at(-1)!.status !== "succeeded"; i++) await pass();
    expect(fired).toBe(retry !== "does not come");
    const last = (await t.runs()).at(-1)!;
    const seen = (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId}`).join("\n");
    process.stdout.write(`REFUSED SAVE, retry ${retry}: heard=${await t.heard(WORDS)} answers=${await t.answerCount()} boxes=${t.boxes.size} knew=${JSON.stringify((await t.turns()).map(turn => turn.before))}\n${seen}\n`);
    expect(last.status, seen).toBe("succeeded");
    expect(t.boxes.has(box!), "the only copy of the unsaved turn is kept").toBe(true);
    expect(await t.heard(WORDS), seen).toBe(1);
    expect(await t.answerCount()).toBe(3);
    const request = (await t.turns()).find(turn => turn.text?.includes(WORDS));
    expect(request?.text).toContain("Before repeating an external action, first check whether it took effect.");
    // A provider that works again may give out either sandbox: nothing is put to the model twice.
    if (!retry.endsWith("works again")) expect(t.boxes.size).toBe(2);
  }, 200_000);
});
