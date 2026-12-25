// Fork: a box whose finished turn could not be saved is not given to the next message. The owner's own retry of that
// save may come at any moment of the next start; whichever comes first, a person's message reaches the model once.
// Once the server's own recovery has that turn's files, the box is as good as before: the next message goes on in it.
// Real queue, worker, PostgreSQL, executor and Runner; the sandbox provider is a stand-in at its plug-in's RPC edge.
import { existsSync } from "node:fs";
import { writeFile } from "node:fs/promises";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agentWakeupRequests, environmentLeases, heartbeatRuns, issueRecoveryActions, issues, nativeHarnessBackups, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { warmIdleCloseRetryTiming, warmNativeSessionHeldOnSandbox } from "./native-session-executor.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

const WORDS = "Check April too.";
type Conversation = "saved" | "only in the sandbox";
const SAVED = "saved", ONLY_THERE = "only in the sandbox";
/** A delay no other timer has: the owner's retry is caught by it and fired by the test. */
const MARKED_MS = 3_600_123;

describeEmbeddedPostgres("a box whose finished turn could not be saved", () => {
  const retryMs = warmIdleCloseRetryTiming.retryMs;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const retries: Array<() => void> = [];
  afterEach(async () => { warmIdleCloseRetryTiming.retryMs = retryMs; globalThis.setTimeout = real; retries.length = 0; await leave(); await t?.close(); });
  /** The next case advances the clock of the whole database. This one's task is over by then. */
  async function leave() {
    if (!t) return;
    await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    for (const { id, status } of await t.runs()) {
      if (status === "queued" || status === "scheduled_retry") await t.heartbeat.cancelRun(id, "Stopped").catch(() => undefined);
    }
  }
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

  const held = (box: string, ownerRunId: string) => warmNativeSessionHeldOnSandbox({ environmentId: t.environmentId, providerLeaseId: box, ownerRunId });
  /** The owner's retry comes. While the file recovery has the sandbox open it comes to nothing, and is owed again. */
  const letOwnerGo = (box: string, ownerRunId: string) => expect.poll(async () => {
    const owed = retries.length;
    if (held(box, ownerRunId)) retries.at(-1)!();
    await expect.poll(() => !held(box, ownerRunId) || retries.length > owed, { timeout: 20_000 }).toBe(true);
    return held(box, ownerRunId);
  }, { timeout: 40_000, interval: 200 }).toBe(false);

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
      expect(held(box!, second.id)).toBe(true);
      fired = true;
      await letOwnerGo(box!, second.id);
      if (retry.endsWith("works again")) t.provider.refuse = () => false;
    }
    if (retry === "comes once the next message has its run") {
      // The server's own recovery holds a message back while it tries. Here its try is over, and it couldn't read the files.
      await expect.poll(async () => (await t.holds()).map(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state), { timeout: 20_000 }).toContain("exhausted");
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

  /** A finished turn whose files the provider refuses to give out until its run ends. Then its sandbox is stopped, and its
   * warm owner has let go. The conversation of that turn is saved, or it is only in the sandbox. */
  async function refusedTurn(conversation: Conversation, folder: "readable" | "unreadable") {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    const saved = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .filter(save => save.status === "current").map(save => save.runId);
    await expect.poll(saved, { timeout: 15_000 }).toContain(first!.id);
    const [box] = t.boxes.keys();
    const note = t.boxes.get(box!)!.outside("/box/own-notes.txt");
    await writeFile(note, "Kept outside the work folder.");
    t.provider.reopenRecordedFolder = folder === "readable";
    let everything = conversation === ONLY_THERE;
    t.provider.refuse = tr => tr.providerLeaseId === box && tr.direction === "out" && (everything || !tr.to.includes("/failover-backups/"));
    catchRetries();
    await t.say("The second turn, not saved.");
    const second = (await t.drain()).at(-1)!;
    if (!everything) await expect.poll(saved, { timeout: 15_000 }).toContain(second.id);
    everything = true;
    const row = async () => (await t.runs()).find(run => run.id === second.id)!;
    for (let i = 0; i < 5 && (!retries.length || (await row()).status === "running"); i++) await pass();
    expect(await row()).toMatchObject({ status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted" });
    await letOwnerGo(box!, second.id);
    expect((await lease(second.id)).metadata?.replaceBeforeReuse, "the sandbox is marked").toMatchObject({ runId: second.id });
    // The person writes an hour later.
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{replaceBeforeReuse,recordedAt}',
      to_jsonb(${new Date(Date.now() - 60 * 60_000).toISOString()}::text))` }).where(eq(environmentLeases.heartbeatRunId, second.id));
    return { box: box!, second, note };
  }
  const lease = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))[0]!;

  /** The provider works again, and the server's own recovery has its next try. */
  async function recoverFiles() {
    // The try that was refused is written down as over. One that the server made by itself since can have the files already.
    await expect.poll(async () => (await t.holds()).some(hold => ["scheduled", "complete"]
      .includes((hold.evidence.systemRecovery as { state?: string } | undefined)?.state ?? "")), { timeout: 20_000 }).toBe(true);
    await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', '1'::jsonb)` })
      .where(sql`${issueRecoveryActions.sourceIssueId} = ${t.issueId} and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'scheduled'`);
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
  }
  const recovered = async (runId: string) => (await t.holds()).some(hold => hold.evidence.runId === runId
    && (hold.evidence.workspaceRecovery as { status?: string } | undefined)?.status === "recovered");

  /** Until the message has its answer. Then the server's cleanup has its turn too. */
  async function answered() {
    const over = async () => await t.heard(WORDS) > 0 && (await t.drain()).at(-1)!.status === "succeeded";
    for (let i = 0; i < 9 && !await over(); i++) {
      await pass();
      // A message that came during the recovery is kept with the task. The server looks after such ones at intervals.
      await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) })
        .where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    }
    await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    const runs = await t.runs(), seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId}`).join("\n");
    process.stdout.write(`REFUSED SAVE: heard=${await t.heard(WORDS)} answers=${await t.answerCount()} boxes=${t.boxes.size} knew=${JSON.stringify((await t.turns()).map(turn => turn.before))}\n${seen}\n`);
    expect(runs.at(-1)!.status, seen).toBe("succeeded");
    expect(await t.heard(WORDS), seen).toBe(1);
    expect(await t.answerCount()).toBe(3);
    return runs.at(-1)!;
  }

  boxIt.each([[SAVED, "this server"], [ONLY_THERE, "this server"], [SAVED, "another server"], [ONLY_THERE, "another server"]] as const)(
    "goes on in the same sandbox when the files were recovered first: conversation %s, next message on %s", async (conversation, where) => {
    const { box, second, note } = await refusedTurn(conversation, "readable");
    t.provider.refuse = () => false;
    await recoverFiles();
    expect(await recovered(second.id)).toBe(true);
    const other = where === "another server" ? await t.otherServer() : null;
    await t.say(WORDS, { refreshTools: true }, other?.wakeup);
    await answered();
    expect([...t.boxes.keys()]).toEqual([box]);
    expect(existsSync(note), "what the agent kept outside its folder").toBe(true);
    expect((await t.turns()).map(turn => turn.before), "the conversation goes on").toEqual([0, 1, 2]);
    expect((await lease(second.id)).metadata).not.toHaveProperty("replaceBeforeReuse");
  }, 200_000);

  boxIt.each([[SAVED, "this server"], [ONLY_THERE, "this server"], [SAVED, "another server"], [ONLY_THERE, "another server"]] as const)(
    "keeps the old sandbox for good when its files were never recovered: conversation %s, next message on %s", async (conversation, where) => {
    const { box, second, note } = await refusedTurn(conversation, "unreadable");
    expect(await recovered(second.id)).toBe(false);
    const other = where === "another server" ? await t.otherServer() : null;
    await t.say(WORDS, { refreshTools: true }, other?.wakeup);
    const last = await answered();
    expect(t.boxes.size).toBe(2);
    expect(t.boxes.has(box), "the only copy of the unsaved turn is kept").toBe(true);
    expect(existsSync(note)).toBe(true);
    const old = await lease(second.id);
    expect(old.metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ runId: last.id });
    // "retire" hands the sandbox to the cleanup, which destroys it at the latest when the time for left files is over.
    expect(old.metadata?.reusableSandboxKeptAfterReplacement).not.toHaveProperty("disposition");
    expect(old.status).toBe("released");
  }, 200_000);

  boxIt("a message that comes when the recovery has the files, but isn't done yet, waits for it", async () => {
    const { box, second, note } = await refusedTurn(ONLY_THERE, "readable");
    t.provider.refuse = () => false;
    type Call = (plugin: string, method: string, ...args: unknown[]) => Promise<unknown>;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    // The recovery reads the files, stops the sandbox, and only then writes that it is done.
    let go = () => {}, there = false, read = false;
    const gate = new Promise<void>(resolve => { go = resolve; });
    manager.call = async (plugin, method, ...args) => {
      if (method === "environmentSyncOut") read = true;
      if (!there && method === "environmentStopLease" && read) { there = true; await gate; }
      return call.call(manager, plugin, method, ...args);
    };
    const recovery = recoverFiles();
    try {
      await expect.poll(() => there, { timeout: 20_000 }).toBe(true);
      await t.say(WORDS, { refreshTools: true });
      const tried = pass();
      await t.heartbeat.resumeQueuedRuns();
      go();
      await Promise.all([recovery, tried]);
    } finally { go(); manager.call = call; }
    expect(await recovered(second.id)).toBe(true);
    await answered();
    expect([...t.boxes.keys()]).toEqual([box]);
    expect(existsSync(note)).toBe(true);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
  }, 200_000);

  boxIt.each([SAVED, ONLY_THERE] as const)("a start that looked just before the recovery was done takes a new sandbox and leaves the old one: conversation %s", async conversation => {
    const { box, second, note } = await refusedTurn(conversation, "readable");
    t.provider.refuse = () => false;
    await recoverFiles();
    expect(await recovered(second.id)).toBe(true);
    // Delay publication of the actual repair receipt until the provider gets the request for a new sandbox.
    // The choice of sandbox reads the database itself, including the old mark, without that receipt.
    const receipt = and(eq(workspaceOperations.companyId, t.companyId), eq(workspaceOperations.heartbeatRunId, second.id),
      eq(workspaceOperations.phase, "workspace_recovery"));
    const withheld = await t.db.update(workspaceOperations).set({ status: "running" })
      .where(and(receipt, eq(workspaceOperations.status, "succeeded"))).returning({ id: workspaceOperations.id });
    expect(withheld).toHaveLength(1);
    let published = false;
    t.provider.create = async () => {
      await t.db.update(workspaceOperations).set({ status: "succeeded" }).where(eq(workspaceOperations.id, withheld[0]!.id));
      published = true;
      return false;
    };
    await t.say(WORDS, { refreshTools: true });
    const last = await answered();
    expect(published).toBe(true);
    expect(t.boxes.size).toBe(2);
    expect(t.boxes.has(box)).toBe(true);
    expect(existsSync(note)).toBe(true);
    expect((await lease(second.id)).metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ runId: last.id });
    expect((await lease(second.id)).metadata?.reusableSandboxKeptAfterReplacement).not.toHaveProperty("disposition");
  }, 200_000);
});
