// Fork: a conversation goes on in a new sandbox, and its agent is told that what it kept beside its work folder can be missing.
// Real queue, PostgreSQL, executor, Runner and sandboxes. Only the provider's answers and the model are stand-ins.
import { existsSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { desc, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { environmentService } from "../environments.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { newSandboxNotice } from "./new-sandbox-notice.fork.js";

const TOLD = "You are in a new sandbox since your last turn.";
/** What an agent leaves beside its work folder: a clone with work that it never pushed. */
const BESIDE = "/box/scratch/clone/not-pushed.txt";

describeEmbeddedPostgres("an agent whose conversation goes on in a new sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });

  const leaseOf = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId))
    .orderBy(desc(environmentLeases.acquiredAt)).limit(1))[0]!;
  const holdsFile = (providerLeaseId: string | null) => existsSync(t.boxes.get(providerLeaseId!)!.outside(BESIDE));
  /** The message's own turn, as the model got it. */
  async function answer(words: string) {
    await t.say(words);
    const run = (await t.drain()).at(-1)!;
    return { run, lease: await leaseOf(run.id), turn: (await t.turns()).findLast(turn => turn.text!.includes(words)) };
  }
  /** One answered message whose conversation is saved. Its sandbox sleeps, with a file beside the work folder. */
  async function asleepAfterFirstTurn() {
    const { run, lease } = await answer("Check March.");
    expect(run.status, run.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    const file = t.boxes.get(lease.providerLeaseId!)!.outside(BESIDE);
    await mkdir(dirname(file), { recursive: true });
    await writeFile(file, "work");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    const closed = await leaseOf(run.id);
    const stopped = await t.pluginWorkerManager.call(String(closed.metadata!.pluginId), "environmentStopLease", { driverKey: closed.provider!,
      companyId: t.companyId, environmentId: t.environmentId, issueId: t.issueId, config: {}, providerLeaseId: closed.providerLeaseId!,
      resourceDisposition: "stop_and_retain" });
    await environmentService(t.db).releaseLease(closed.id, "released", { cleanupStatus: "success",
      remoteExecutionTermination: remoteTerminationReceipt(closed, stopped)! });
    return { run, old: lease.providerLeaseId };
  }

  boxIt("is told so once when the old one doesn't wake, and never in a sandbox that does", async () => {
    const { run: first, old } = await asleepAfterFirstTurn();
    const woken = await answer("Check April.");
    expect(woken.run, woken.run.error ?? "woken").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(woken.lease.providerLeaseId).toBe(old);
    expect(woken.turn).toMatchObject({ before: 1, text: expect.not.stringContaining(TOLD) });

    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    t.provider.resume = () => "refused";
    const moved = await answer("Check May.");
    t.provider.resume = undefined;
    expect(moved.run, moved.run.error ?? "moved").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(moved.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement", reason: "resume_failed" });
    expect([holdsFile(old), holdsFile(moved.lease.providerLeaseId)], "the file stays behind").toEqual([true, false]);
    expect(moved.turn).toMatchObject({ before: 2, text: expect.stringContaining(TOLD) });
    expect(await newSandboxNotice(t.db, { companyId: t.companyId, runId: moved.run.id }), "asked again after its own turn").toBeNull();

    const after = await answer("Check June.");
    expect(after.run, after.run.error ?? "after").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(after.lease.providerLeaseId).toBe(moved.lease.providerLeaseId);
    expect(after.turn).toMatchObject({ before: 3, text: expect.not.stringContaining(TOLD) });
  }, 180_000);

  boxIt("is told so by the first turn there when the old one is gone and a start fell before it", async () => {
    const { run: first } = await asleepAfterFirstTurn();
    expect(await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
      .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).toHaveLength(1);
    let refused = 0;
    t.provider.reopenRecordedFolder = true;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/provider-pack") && refused < 1 && ++refused > 0;
    resetBacklogContinuationPacingForTests(t.db);
    const fell = await answer("Check April.");
    expect(fell.run.status).toBe("failed");
    expect(fell.turn, "the model heard nothing").toBeUndefined();
    // The server's own periodic work, with every wait it recorded already over.
    for (const end = Date.now() + 120_000; Date.now() < end && await t.heard("Check April.") === 0;) {
      const later = new Date(Date.now() + 60 * 60_000);
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
    }
    const last = (await t.runs()).at(-1)!;
    expect(last, last.error ?? "last").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).at(-1)).toMatchObject({ before: 1, text: expect.stringContaining(TOLD) });
  }, 180_000);
});
