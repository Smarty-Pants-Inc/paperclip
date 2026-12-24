// Fork: a run has failed, and then its sandbox is gone. Its unsaved files can't be had any more, so the server goes on from the last saves by itself.
// The failure's own record must not stop that: the message would wait for good. When the new start falls as well, a person is told.
// Real queue, PostgreSQL, object store, executor and Runner; the sandbox provider and the model are stand-ins.
import { eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { environmentLeases, issueRecoveryActions, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check May too.";
type Provider = { call: (plugin: string, method: string, params: any) => Promise<unknown> };

describeEmbeddedPostgres("a failed run whose sandbox is gone", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  afterEach(async () => { await t?.close(); }, 180_000);

  /** From now on the provider has none of the task's sandboxes, and says so in its own words. Another task's sandbox stands. */
  async function lose() {
    const lost = [...t.boxes.keys()], manager = t.pluginWorkerManager as unknown as Provider, call = manager.call;
    const [one] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, lost[0]!)).limit(1);
    const { providerLeaseId } = await call("", "environmentAcquireLease", {}) as { providerLeaseId: string }, { id: _id, ...mine } = one!;
    await t.db.insert(environmentLeases).values({ ...mine, heartbeatRunId: null, issueId: null, executionWorkspaceId: null, providerLeaseId, status: "released",
      releasedAt: new Date(), metadata: { provider: mine.provider } });
    manager.call = async (plugin, method, params) => {
      const id = params.providerLeaseId, isLost = lost.includes(id ?? params.lease?.providerLeaseId);
      if (method === "environmentResumeLease" && isLost) return { providerLeaseId: null, metadata: { expired: true } };
      if (["environmentStopLease", "environmentDestroyLease"].includes(method) && isLost) return { providerLeaseId: id, state: "destroyed" };
      if (["environmentExecute", "environmentSyncIn", "environmentSyncOut", "environmentRunnerIngressEndpoint"].includes(method) && isLost) throw new Error("boat_sandbox_not_found");
      if (method === "environmentInspectLease") return { providerLeaseId: id, state: t.boxes.has(id) ? "active" : "destroyed" };
      return call(plugin, method, params);
    };
    for (const id of lost) { const box = t.boxes.get(id)!; t.boxes.delete(id); await box.stop(); }
  }
  /** What a server's own clock does. */
  async function pass() {
    await t.heartbeat.reapOrphanedRuns();
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0 });
    await t.heartbeat.sweepPendingCleanupLeases();
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup as never);
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    await t.heartbeat.resumeQueuedRuns();
  }
  /** As if so many minutes had gone by for the saving of the files. */
  const minutesLater = (minutes: number) => t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery}',
    ${issueRecoveryActions.evidence}->'systemRecovery' || (select coalesce(jsonb_object_agg(key, to_jsonb((value #>> '{}')::numeric - ${minutes * 60_000}::numeric)), '{}'::jsonb)
      from jsonb_each(${issueRecoveryActions.evidence}->'systemRecovery') where key in ('firstFailureAt', 'deadlineAt', 'nextAttemptAt') and jsonb_typeof(value) = 'number'))` })
    .where(sql`${issueRecoveryActions.evidence}->'systemRecovery' is not null`);
  const show = async () => [...(await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"}`), ...(await t.db.select().from(issueRecoveryActions)
    .where(eq(issueRecoveryActions.sourceIssueId, t.issueId))).map(hold => `${hold.cause} ${hold.status}/${hold.outcome} ${hold.ownerType} ${(hold.evidence.systemRecovery as { state?: string } | undefined)?.state ?? ""}`)].join("\n");

  /** Two answered turns, both saved, and a third message whose run has failed. Its sandbox is gone. */
  async function failed(when: string) {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    for (const words of ["Check March.", "Check April."]) { await t.say(words); await t.drain(); }
    const good = await t.runs();
    expect(good.map(run => run.status), good.map(run => run.error).join()).toEqual(["succeeded", "succeeded"]);
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, good[1]!.id))).map(row => row.status), { timeout: 120_000 }).toContain("current");
    if (when === "at the opening") {
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      for (const box of t.boxes.values()) box.halt();
      await t.holdNextResume();
      await t.say(WORDS);
      await t.drain();
      expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
      await lose();
    } else {
      await t.holdNextTurn();
      void t.say(WORDS).catch(() => undefined);
      void t.heartbeat.resumeQueuedRuns();
      await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(3);
      const [box] = t.boxes.values();
      box!.halt();
      await expect.poll(async () => { await pass(); return (await t.runs()).at(-1)!.status; }, { timeout: 420_000, interval: 1_000 }).toBe("failed");
      await lose();
    }
    return (await t.runs()).at(-1)!;
  }

  boxIt.each(["at the opening", "in its turn"])("%s: the message is answered", async when => {
    await failed(when);
    const from = (await t.runs()).length;
    const goesOn = async () => { await pass(); return (await t.runs()).slice(from).some(run => run.status === "succeeded"); };
    // The provider is asked for the files again, for some minutes. Then the server goes on without them.
    await expect.poll(goesOn, { timeout: 100_000, interval: 1_000 }).toBe(true).catch(() => undefined);
    for (let minutes = 0; minutes < 180 && !await goesOn(); minutes += 10) { await minutesLater(10); await pass(); await t.drain(); }
    expect((await t.runs()).at(-1)!.status, await show()).toBe("succeeded");
    if (when === "at the opening") expect(await t.heard(WORDS), "answered once").toBe(1);
    const runs = (await t.runs()).length;
    for (let again = 0; again < 3; again++) await pass();
    expect((await t.runs()).length, "and once is enough").toBe(runs);
  }, 900_000);

  boxIt.each(["once", "for good"])("the new start falls as well, %s: the message is answered after all, or a person is told", async how => {
    await failed("at the opening");
    const from = (await t.runs()).length, refuse = t.provider.refuse;
    // Nothing can be sent into the new sandbox.
    t.provider.refuse = ({ direction }) => direction === "in";
    const later = async (minutes: number) => { await minutesLater(minutes); await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + minutes * 60_000)); for (let again = 0; again < 5; again++) await pass(); await t.drain(); };
    const ended = async () => (await t.runs()).slice(from).filter(run => run.startedAt && !["queued", "running", "scheduled_retry"].includes(run.status)).length;
    await expect.poll(async () => { await pass(); return ended(); }, { timeout: 100_000, interval: 1_000 }).toBeGreaterThan(0).catch(() => undefined);
    for (let tries = 0; tries < 6 && !await ended(); tries++) await later(10);
    expect(await ended(), await show()).toBeGreaterThan(0);
    if (how === "once") t.provider.refuse = refuse;
    const asked = async () => (await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId)))
      .filter(hold => hold.ownerType === "board" && !["cancelled"].includes(hold.status) && hold.outcome !== "restored" && hold.nextAction);
    for (let tries = 0; tries < 20 && !await t.heard(WORDS) && !(await asked()).length; tries++) await later(30);
    const heard = await t.heard(WORDS), told = await asked();
    expect(heard <= 1, "never twice").toBe(true);
    if (how === "once") expect(heard, await show()).toBe(1);
    else expect(told.length, await show()).toBeGreaterThan(0);
  }, 900_000);
});
