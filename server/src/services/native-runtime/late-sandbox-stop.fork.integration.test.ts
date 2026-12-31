// Fork: a start fell while it opened the saved conversation. To save its files the server wakes the sandbox and stops it again. On a crowded host
// all that takes longer than a task waits, so the task went on the moment the files were saved, seconds before that last stop was confirmed: in
// another sandbox, and the old one stayed held for good. Real queue, PostgreSQL, object store, executor and Runner; only the provider and the
// model are stand-ins.
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, environmentLeases, issueRecoveryActions, nativeHarnessBackups, workspaceOperations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const FELL = "Check April too.";

describeEmbeddedPostgres("a fallen start's sandbox whose stop is confirmed late", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let letItStop: () => void = () => undefined;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(sql`${agents.id} <> ${t.agentId}`);
    t.provider.reopenRecordedFolder = true;
    resetBacklogContinuationPacingForTests(t.db);
  });
  afterEach(async () => { letItStop(); await t?.close(); });

  const filesSaved = async () => (await t.db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.issueId, t.issueId), eq(workspaceOperations.phase, "workspace_recovery"), eq(workspaceOperations.status, "succeeded")))).length > 0;
  const leaseOf = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))[0]!;
  const fell = async () => (await t.runs()).at(-1)!.status === "failed";
  const goneOn = async () => (await t.holds()).some(hold => hold.evidence.freshContinuation !== undefined);
  const seen = async () => [...(await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} ${run.error ?? ""}`),
    ...(await t.holds()).map(hold => `hold ${hold.cause} ${hold.status} ${hold.outcome ?? "-"} ${JSON.stringify([hold.evidence.systemRecovery, hold.evidence.freshContinuationCheck])}`),
    ...(await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))).map(lease =>
      `lease ${lease.providerLeaseId} ${lease.leasePolicy} ${lease.status} ${JSON.stringify(lease.metadata)}`), JSON.stringify(await t.opens())].join("\n");

  /** Until `done`, or this says what the server had written down by then. */
  async function until(done: () => Promise<boolean>, what: string) {
    for (const end = Date.now() + 60_000; !await done(); await new Promise(resolve => setTimeout(resolve, 1_000))) {
      if (Date.now() > end) throw new Error(`${what}\n${await seen()}`);
    }
  }

  /** One saved turn, and a start that falls while it opens the conversation. Its sandbox is stopped, woken for its files and stopped again.
   * The files are saved now, and the last stop is `answer`. */
  async function filesSavedAndStopping(answer: "is still on its way" | "is refused") {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(save => save.status === "current"), { timeout: 30_000 }).toBe(true);
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    for (const box of t.boxes.values()) box.halt();
    let asked = false, confirmed = false, awake = false, fetched = () => undefined as void;
    const folder = new Promise<void>(resolve => { fetched = resolve; });
    const stopped = new Promise<void>(resolve => { letItStop = () => { confirmed = true; fetched(); resolve(); }; });
    const [own] = t.boxes.keys();
    t.provider.before = async (method, providerLeaseId) => {
      // The server wakes the sandbox itself to fetch its folder. That can take longer than the ten minutes.
      if (method === "environmentResumeLease" && providerLeaseId === own && await fell() && !await filesSaved()) { awake = true; await folder; }
      if (method !== "environmentStopLease") return;
      const mine = providerLeaseId === own && await filesSaved();
      t.provider.refuseStop = mine && answer === "is refused" && !confirmed;
      asked ||= mine;
      if (mine && answer === "is still on its way") await stopped;
    };
    await t.holdNextResume();
    await t.say(FELL);
    const fallen = (await t.drain()).at(-1)!;
    expect(fallen, fallen.error ?? "fallen start").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    const saving: Promise<unknown>[] = [];
    const save = () => saving.push(t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }).then(() => settleUnrecoverableExecutions(t.db, new Date())));
    await until(async () => { save(); return awake; }, "the server wakes the sandbox for its files");
    const box = (await leaseOf(fallen.id)).providerLeaseId!;
    // The server looks every few minutes.
    let minutes = 0;
    const look = () => settleUnrecoverableExecutions(t.db, new Date(Date.now() + (minutes += 4) * 60_000));
    while (minutes < 12) {
      await look();
      expect(await goneOn(), `${minutes} minutes, and the folder is not fetched yet`).toBe(false);
    }
    fetched();
    await until(async () => { save(); return asked; }, "the files are saved, and the sandbox is told to stop");
    return { first: first!, fallen, box, look: () => { saving.push(look()); },
      /** The provider confirms the stop now. */
      confirm: async () => {
        letItStop();
        await Promise.all(saving);
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await expect.poll(async () => (await leaseOf(fallen.id)).status, { timeout: 30_000 }).not.toBe("pending_cleanup");
      } };
  }

  /** The task has waited as long as it waits. It is decided that it goes on, and nothing has started yet. */
  async function goesOnWithoutTheStop(answer: "is still on its way" | "is refused") {
    const stopping = await filesSavedAndStopping(answer);
    await until(async () => { stopping.look(); return goneOn(); }, "the task goes on without the stop");
    expect(await leaseOf(stopping.fallen.id), await seen()).toMatchObject({ leasePolicy: "retain_on_failure", status: "pending_cleanup" });
    return stopping;
  }

  async function expectSameConversation(first: { nativeSessionId: string | null }, texts: string[]) {
    const saw = await seen(), turns = await t.turns(), last = (await t.runs()).at(-1)!;
    expect(last, saw).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(turns.map(turn => turn.before), saw).toEqual([0, ...texts.map((_, index) => index + 1)]);
    texts.forEach((text, index) => expect(turns[index + 1]!.text).toContain(text));
  }

  // It usually comes seconds later, when the next start has just begun.
  boxIt("the next start gets the same sandbox back when the stop is still on its way and is confirmed as that start begins", async () => {
    const { first, box, confirm } = await goesOnWithoutTheStop("is still on its way");
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await until(async () => (await t.runs()).length > 2, "the next start begins");
    letItStop();
    await t.drain();
    await expectSameConversation(first, [FELL]);
    expect((await t.runs()).filter(run => run.status === "failed"), await seen()).toHaveLength(1);
    expect((await leaseOf((await t.runs()).at(-1)!.id)).providerLeaseId, await seen()).toBe(box);
    await confirm();
  }, 280_000);

  boxIt.each(["is still on its way", "is refused"] as const)("the same sandbox comes back when the stop %s and is confirmed before the next start", async answer => {
    const { first, fallen, box, confirm } = await goesOnWithoutTheStop(answer);
    await confirm();
    expect(await leaseOf(fallen.id), await seen()).toMatchObject({ leasePolicy: "reuse_by_environment", status: "released" });
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.drain();
    await expectSameConversation(first, [FELL]);
    expect((await leaseOf((await t.runs()).at(-1)!.id)).providerLeaseId).toBe(box);
    expect(t.boxes.size, await seen()).toBe(1);
  }, 280_000);

  // Until here the next start came on the server that had the fallen one, or after the stop. Servers can share the folder that holds the Runner's state.
  const SERVERS = ["this server", "another server with the same folder", "another server"];
  boxIt.each(SERVERS)("a start on %s waits for a stop that the provider refuses at first, asks again and gets the same sandbox back", async which => {
    const { first, box, confirm } = await goesOnWithoutTheStop("is refused");
    const wakeup = which === "this server" ? t.heartbeat.wakeup
      : (await t.otherServer({ sameDisk: which === "another server with the same folder" })).wakeup as unknown as typeof t.heartbeat.wakeup;
    const going = deliverReconciledExecutions(t.db, wakeup);
    await until(async () => (await t.runs()).length > 2, "the next start begins");
    const refused = () => t.cleanup.filter(call => call.method === "environmentStopLease" && call.providerLeaseId === box).length, before = refused();
    // The start asks for the stop itself and hears no. The provider says yes the next time.
    await until(async () => refused() > before || (await t.runs()).at(-1)!.finishedAt !== null, "the start asks for the open stop itself");
    letItStop();
    await going;
    await t.drain();
    await expectSameConversation(first, [FELL]);
    expect((await t.runs()).filter(run => run.status === "failed"), await seen()).toHaveLength(1);
    expect((await leaseOf((await t.runs()).at(-1)!.id)).providerLeaseId, await seen()).toBe(box);
    expect(t.boxes.size, await seen()).toBe(1);
    await confirm();
  }, 280_000);
});
