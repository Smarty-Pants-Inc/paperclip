// Fork: a start that first opens the last turn's Runner again, only to save its idle conversation, and whose Pi gives no
// answer there. It costs the task no conversation: the same one goes on, in a box of its own, with its whole history.
// Real queue, PostgreSQL, executor and Runner; the first server is a process of its own, and only the sandbox provider and
// the model are stand-ins.
import { once } from "node:events";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const WORDS = "Check April too.", NEXT = "Check May as well.";

describeEmbeddedPostgres("a start whose Pi gives no answer while the last turn is saved", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    t.provider.bootsAnew = true;
  });
  afterEach(async () => { await t?.close(); });

  async function pass(minutes: number) {
    const later = new Date(Date.now() + minutes * 60_000);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await reconcileAbandonedExecutionControl(t.db, later);
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }
  boxIt.each(["the server's next start", "a message"])("goes on with the conversation: %s", async next => {
    const other = await t.otherServer(), wake = { issueId: t.issueId };
    await other.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: wake, contextSnapshot: { ...wake, taskId: t.issueId } });
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    const gone = once(other.child, "exit");
    other.child.kill("SIGKILL");
    await gone;
    for (const box of t.boxes.values()) box.halt();
    await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) }).where(sql`${nativeRunFinalizations.leaseOwner} is not null`);
    await t.holdNextResume();
    await t.say(WORDS);
    await t.drain();
    const fallen = (await t.runs())[1]!;
    expect(fallen, fallen.error ?? "slow start").toMatchObject({ status: "failed", nativeSessionId: first!.nativeSessionId,
      resultJson: { failureCause: "native_predecessor_retirement_unproven" } });
    if (next === "a message") await t.say(NEXT);
    for (let n = 0; n < 6 && !(await t.runs()).slice(2).some(run => run.status === "succeeded"); n++) await pass(n < 2 ? 1 : 20);
    const last = (await t.runs()).at(-1)!, opens = await t.opens();
    expect(last, last.error ?? "last").toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    expect(opens.every(open => open.thread === opens[0]!.thread), "one conversation").toBe(true);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect([await t.heard(WORDS), await t.heard(NEXT)]).toEqual([1, next === "a message" ? 1 : 0]);
  }, 500_000);
});
