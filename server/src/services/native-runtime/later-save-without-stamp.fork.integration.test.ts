// Fork: a person writes on before the save after the first answer is finished, so that save is given up. The next start falls before its
// turn. The Runner's own end then makes the first save of this conversation, whole, after the sandbox has gone over to that start.
// It is noted only on the run before, and the start's own row names no save at all. The next message goes on from it, in the same
// conversation. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeHarnessBackups } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { retiredSourceAuthorizesNativeBackupRestore } from "./native-retired-backup-source.js";

type Run = typeof heartbeatRuns.$inferSelect;
const MARCH = "Check March.", APRIL = "And April?", MAY = "And May?", JUNE = "And June?";

describeEmbeddedPostgres("the first save of a conversation comes after its sandbox went over to a start that fell", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, shared = false, alone: undefined | (() => Promise<void>);
  // The hooks run in this order: close the task while its database is still open.
  afterEach(async () => {
    if (!t) return;
    // The next case moves the clock of the whole database. This one's task is over by then.
    await t.db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    await alone?.();
    alone = undefined;
    await t.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  const seen = async () => `${(await t.runs()).map(run => `${run.id.slice(0, 6)} ${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`).join("\n")}`;
  const leasesOf = (run: Run) => t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
  /** No run is left to do. Servers that share their work start one a moment after it was asked for. */
  async function ended() {
    if (shared) await expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);
    return t.drain();
  }

  /** Two answers, and no save is finished: the first one is still being copied when the person writes on, and again. The third start
   * has the sandbox when that copy ends, and falls at its own upload. The save that the Runner's end makes then is the only one. */
  async function fallsBeforeAnySave(several: boolean) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); // Only shareWork, below, makes this process such a server.
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared = several));
    if (shared) alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    t.provider.reopenRecordedFolder = true;
    let releaseCopy!: () => void;
    const copying = new Promise<void>(resolve => { releaseCopy = resolve; });
    let held = 0, refused = false;
    t.provider.refuse = async ({ direction, from, to }) => {
      if (direction === "out" && from.includes("/.paperclip-checkpoint-")) { held++; await copying; }
      return direction === "in" && to.includes("/sessions/") && (await t.runs()).length > 2 && !refused && (refused = true);
    };
    try {
      for (const [n, words] of [MARCH, APRIL].entries()) {
        await t.say(words);
        void t.heartbeat.resumeQueuedRuns();
        await expect.poll(async () => (await t.runs())[n]?.status, { timeout: 90_000, interval: 50, message: words }).toBe("succeeded");
      }
      expect(held, "the save after the first answer is being copied").toBe(1);
      expect(await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)), "and none is finished").toEqual([]);
      await t.say(MAY, { refreshTools: true });
      void t.heartbeat.resumeQueuedRuns();
      await expect.poll(async () => { const third = (await t.runs())[2]; return third ? (await leasesOf(third)).length : 0; }, { timeout: 90_000, interval: 50 }).toBe(1);
    } finally { releaseCopy(); }
    await ended();
    expect(refused).toBe(true);
    t.provider.refuse = () => false;
    const [first, second, fallen] = await t.runs();
    expect(fallen, await seen()).toMatchObject({ status: "failed", runtimeMode: "native" });
    const stamps = await Promise.all([first!, second!, fallen!].map(async run => Boolean((await leasesOf(run))[0]!.metadata?.nativeHarnessBackup)));
    expect(stamps, "the save is noted on the run before, and not on the start that fell").toEqual([false, true, false]);
    return { first: first!, second: second!, fallen: fallen! };
  }
  /** The server's own passes, half a minute apart, until `done` says so. */
  async function serverGoesOn(done: () => Promise<boolean>) {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let round = 0; round < 20 && !await done(); round++) {
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, new Date());
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await ended();
      if (await done()) return;
      await advanceStoredTimeBesideWork(t.db, 30_000);
    }
    expect(await done(), await seen()).toBe(true);
  }

  boxIt.each([["one server", "one", false], ["a server that shares its work", "one", true], ["two servers", "two", true]] as const)(
    "the next message goes on in the same conversation: %s", async (_name, count, several) => {
      const { first } = await fallsBeforeAnySave(several);
      const other = count === "two" ? await t.otherServer({ sharesWork: true, sameDisk: true }) : null;
      // The person can be told to wait. Her message is saved all the same.
      await t.say(JUNE).catch(() => undefined);
      await advanceStoredTimeBesideWork(t.db, 2 * 60_000);
      if (other) { await Promise.all([other.takesOver(), t.heartbeat.promoteDueScheduledRetries(new Date()), t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 })]); await other.drain(); }
      await serverGoesOn(async () => (await ended()).at(-1)!.status === "succeeded" && await t.heard(JUNE) > 0);
      expect((await t.runs()).at(-1)!.nativeSessionId, await seen()).toBe(first.nativeSessionId);
      expect((await t.opens()).filter(open => open.event === "start"), "one conversation of the model").toHaveLength(1);
      expect([await t.heard(MAY), await t.heard(JUNE)], "each message without an answer once").toEqual([1, 1]);
      const turns = await t.turns(), at = (words: string) => turns.findIndex(turn => turn.text!.includes(words));
      expect(turns[at(MAY)]!.before, "it knows both answers").toBe(2);
      expect(at(MAY), "in the order in which they were written").toBeLessThanOrEqual(at(JUNE));
    }, 400_000);

  boxIt("only this save, of this conversation, with its last answer, after a start that did nothing", async () => {
    const { second, fallen } = await fallsBeforeAnySave(false);
    await advanceStoredTimeBesideWork(t.db, 2 * 60_000);
    await serverGoesOn(async () => { const [lease] = await leasesOf(fallen); return lease!.leasePolicy === "retain_on_failure" && lease!.status === "released"; });
    const [before] = await leasesOf(second), [tip] = await leasesOf(fallen);
    const stamp = readNativeHarnessBackupStamp(before!.metadata!.nativeHarnessBackup, before!.providerLeaseId!)!;
    const opens = (sha = stamp.manifestSha256) => retiredSourceAuthorizesNativeBackupRestore(t.db, { companyId: t.companyId, currentRunId: randomUUID(),
      normalizedSessionId: stamp.normalizedSessionId, manifestSha256: sha, targetProviderLeaseId: "another-sandbox",
      manifest: { sourceProviderLeaseId: before!.providerLeaseId!, runnerInstanceId: stamp.runnerInstanceId, normalizedSessionId: stamp.normalizedSessionId } });
    expect(await opens(), "as it is").toBe(true);
    expect.soft(await opens(`sha256:${"0".repeat(64)}`), "another save").toBe(false);

    const leaseWith = async (lease: typeof before, metadata: Record<string, unknown>, why: string) => {
      await t.db.update(environmentLeases).set({ metadata: { ...lease!.metadata, ...metadata } }).where(eq(environmentLeases.id, lease!.id));
      expect.soft(await opens(), why).toBe(false);
      await t.db.update(environmentLeases).set({ metadata: lease!.metadata }).where(eq(environmentLeases.id, lease!.id));
    };
    const noted = before!.metadata!.nativeHarnessBackup as Record<string, unknown>;
    const { nativeHarnessBackup: _noted, ...unsaved } = before!.metadata!;
    await leaseWith(before, { nativeHarnessBackup: { ...noted, normalizedSessionId: randomUUID() } }, "the save on the run before is of another conversation");
    await leaseWith(before, { nativeHarnessBackup: { ...noted, runnerInstanceId: randomUUID() } }, "the save on the run before is of another Runner");
    await t.db.update(environmentLeases).set({ metadata: unsaved }).where(eq(environmentLeases.id, before!.id));
    expect.soft(await opens(), "the run before names no save either").toBe(false);
    await t.db.update(environmentLeases).set({ metadata: before!.metadata }).where(eq(environmentLeases.id, before!.id));
    await leaseWith(tip, { remoteExecutionTermination: null }, "the sandbox's end is not confirmed");

    const runWith = async (run: Run, values: Partial<Run>, why: string) => {
      await t.db.update(heartbeatRuns).set(values).where(eq(heartbeatRuns.id, run.id));
      expect.soft(await opens(), why).toBe(false);
      await t.db.update(heartbeatRuns).set(Object.fromEntries(Object.keys(values).map(key => [key, run[key as keyof Run]]))).where(eq(heartbeatRuns.id, run.id));
    };
    const [fell] = (await t.runs()).filter(run => run.id === fallen.id), [worked] = (await t.runs()).filter(run => run.id === second.id);
    await runWith(fell!, { nativeSessionId: randomUUID() }, "the start without a save was one of another conversation");
    await runWith(worked!, { status: "failed" }, "the run before did not end well");

    const eventIn = async (run: Run, createdAt: Date, why: string) => {
      const [event] = await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: run.id, seq: 1_000_000,
        eventType: "turn.started", createdAt }).returning();
      expect.soft(await opens(), why).toBe(false);
      await t.db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.id, event!.id));
    };
    await eventIn(second, new Date(Date.parse(stamp.completedAt) + 1), "the save is older than the last answer");
    await eventIn(fallen, new Date(Date.parse(stamp.completedAt) - 1), "the start that fell had a turn");

    const saved = and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.manifestSha256, stamp.manifestSha256));
    await t.db.update(nativeHarnessBackups).set({ status: "previous" }).where(saved);
    expect.soft(await opens(), "a newer save is the current one").toBe(false);
    await t.db.update(nativeHarnessBackups).set({ status: "current" }).where(saved);
    expect(await opens(), "as it is, again").toBe(true);
  }, 400_000);
});
