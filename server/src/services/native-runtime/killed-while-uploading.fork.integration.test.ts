// Fork: a server is killed while its start still brings files into the sandbox. No Runner ran for that start, so it
// touched nothing: the next start goes on in the same conversation. Real queue, PostgreSQL, executor, Runner and archive
// scripts, and a real second server process that is killed; the sandbox provider and the model are stand-ins.
import { and, eq, isNotNull } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { recordedBefore } from "../../__tests__/helpers/recorded-before.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../recovery/ownership-invariant-report.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { startsSince } from "./undelivered-attachment.fork.js";

const GO = "Please go on.";

describeEmbeddedPostgres("a server killed while its start uploads into the sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); }, 180_000);

  async function turn(words: string) {
    await t.say(words);
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? words).toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .filter(row => row.status === "current").map(row => row.runId), { timeout: 60_000 }).toEqual([last.id]);
  }

  boxIt.each(["awake", "asleep"] as const)("goes on in the saved conversation, the sandbox was %s", async box => {
    // The real provider stops a sandbox that it takes back, and says so.
    if (box === "asleep") t.provider.stopsAtRelease = true;
    await turn("Check March.");
    await turn("Check April too.");
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" }))
      .toMatchObject({ closed: 1, failed: 0 });
    if (box === "asleep") for (const live of t.boxes.values()) live.halt();
    const other = await t.otherServer();
    let killed = false;
    t.provider.refuse = ({ direction }) => {
      if (direction === "in" && !killed) { killed = true; other.child.kill("SIGKILL"); }
      return false;
    };
    void t.say(GO, { refreshTools: true }, other.wakeup).catch(() => undefined);
    await expect.poll(() => killed, { timeout: 60_000, message: "the start was cut off during an upload" }).toBe(true);
    const [good, cutOff] = (await t.runs()).slice(-2), stillThere = await recordedBefore(t);
    const since = (goodRunId: string, currentRunId: string) => startsSince(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId,
      normalizedSessionId: good!.nativeSessionId!, goodRunId, currentRunId });
    // After the last good run: nothing but this start. Nobody has ended it yet, so for any other start it may still launch a Runner.
    // After the first one: a turn.
    expect(await Promise.all([since(good!.id, cutOff!.id), since(good!.id, good!.id), since((await t.runs())[0]!.id, cutOff!.id)])).toEqual(["none", "other", "other"]);
    // This server's periodic work, a minute later each time. The dead server's hold on the run ends by the clock.
    let minute = 0;
    await expect.poll(async () => {
      const later = new Date(Date.now() + ++minute * 60_000);
      if (minute === 3) await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) })
        .where(and(eq(nativeRunFinalizations.runId, cutOff!.id), isNotNull(nativeRunFinalizations.leaseOwner)));
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(and(eq(nativeRunFinalizations.runId, cutOff!.id), eq(nativeRunFinalizations.phase, "retryable_failure")));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await reconcileAbandonedExecutionControl(t.db, later);
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await runOwnershipReconciliationPass(t.db, { state: createOwnershipReportState(), record: true });
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      return t.heard(GO);
    }, { timeout: 240_000, interval: 250 }).toBe(1);
    const [opened, ...later] = await t.opens();
    expect(later.length).toBeGreaterThan(0);
    expect(later, "the same conversation goes on").toEqual(later.map(() => ({ event: "resume", thread: opened!.thread })));
    // The cut-off start gets a second try as the same run, and that one answers. No other run is needed for the message.
    expect((await t.runs()).find(run => run.id === cutOff!.id)!.status).toBe("succeeded");
    expect(await t.runs()).toHaveLength(3);
    expect((await t.runs()).at(-1)!.status).toBe("succeeded");
    if (box === "asleep") expect(t.boxes.size, "the same sandbox").toBe(1);
    await stillThere();
  }, 400_000);
});
