// Fork: another server is cut off while it starts a run for a person's message, and file recovery can't verify that run's files.
// The run then has two holds: its interruption's, which blocked the task and has the receipt for it, and its files'. The second
// one asked only itself, took the block for somebody's decision, and the task stood still although it said that it goes on.
// Real queue, worker, PostgreSQL, object store, executor, Runner and recovery passes; the other server is a process of its own.
// Only the provider and the model are stand-ins.
// Such a start mostly never had a turn: no Runner got its attach. The conversation is then as the last answer left it, and so are the files.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { requestTaskRetry } from "../task-retry.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a start that was cut off, with files that nobody can verify", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, alone: undefined | (() => Promise<void>);
  afterEach(async () => { await alone?.(); alone = undefined; await t?.close(); });

  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const settled = async () => (await t.holds()).find(hold => hold.evidence.retainedSourceFallback);

  /** No run is left to do. Servers that share their work start one a moment after it was asked for. */
  const ended = () => expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 60_000 }).toBe(0);

  /** One answered message. The next one goes to another server, which ends while it brings its files into the sandbox. */
  async function cutOff(shared: boolean) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    t = await refusingSandboxTask(fixture);
    let takesWork = true;
    if (shared) alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat, () => takesWork);
    await t.say("Check March.");
    await ended();
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    const other = await t.otherServer();
    let cut = false;
    takesWork = false;
    t.provider.refuse = ({ direction }) => { if (direction === "in" && !cut) { cut = true; other.child.kill("SIGKILL"); } return false; };
    void t.say(WORDS, { refreshTools: true }, other.wakeup).catch(() => undefined);
    await expect.poll(() => cut, { timeout: 60_000, message: "the start was cut off during an upload" }).toBe(true);
    takesWork = true;
  }

  /** The server notices the end of the other one, tries its session again and gives it up. That blocks the task. */
  async function giveUp() {
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${(await t.runs()).at(-1)!.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      return (await task()).status;
    }, { timeout: 120_000, interval: 250 }).toBe("blocked");
    // The interruption's hold leaves the run to the files' hold before file recovery has its answer.
    await settleUnrecoverableExecutions(t.db, new Date());
    const holds = await t.holds();
    expect(holds.map(hold => `${hold.cause} ${hold.status}`).sort()).toEqual([
      "native_continuation_requires_reconciliation resolved", "native_session_interrupted cancelled"]);
    // Which of the two blocked the task depends on which was written first.
    expect(holds.filter(hold => hold.evidence.nativeFailureBlock)).toHaveLength(1);
    expect(await settled(), "file recovery has not answered yet").toBeUndefined();
  }
  async function recoverFiles() {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
  }
  /** File recovery opens the sandbox, finds another folder than the one on record, and settles the files' hold for good. */
  const refuseFiles = () => expect.poll(async () => { await recoverFiles(); return (await settled())?.nextAction ?? ""; }, { timeout: 60_000, interval: 250 })
    .toContain("could not verify the previous run's unsaved files, so the task continues from the last saved version");
  /** It finds the same after a start that never had a turn, and leaves the way on to the task's own next look: no file was touched. */
  const leaveFiles = () => expect.poll(async () => { await recoverFiles(); return (await t.holds()).flatMap(hold => readSystemRecovery(hold.evidence)?.state ?? []).at(-1); },
    { timeout: 60_000, interval: 250 }).toBe("exhausted");
  const cut = async () => (await t.runs())[1]!.id;
  /** The start did reach the model, as far as the record says. */
  const turnBegan = async () => { await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: await cut(), seq: 100_000, eventType: "turn.started" }); };
  /** The server's other passes, also an hour from now. */
  async function pass(minutes = 60) {
    for (const now of [new Date(), new Date(Date.now() + minutes * 60_000)]) {
      await settleUnrecoverableExecutions(t.db, now);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(now);
      await ended();
    }
  }

  const opened = async (event: "start" | "resume") => (await t.opens()).filter(open => open.event === event).length;

  boxIt.each([["alone", false], ["beside others", true]] as const)("goes on in the same conversation when the start never had a turn, and answers the message once, the server %s", async (_how, shared) => {
    await cutOff(shared);
    await giveUp();
    await leaveFiles();
    // The next look comes a minute later. Nobody waits for the time that a running recovery of the files would get.
    await pass(2);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect((await task()).status).not.toBe("blocked");
    expect([await opened("start"), (await t.turns()).map(turn => turn.before)], "one conversation, and the answer knows the turn before").toEqual([1, [0, 1]]);
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.body.startsWith("New session"))).toEqual([]);
  }, 280_000);

  boxIt.each(["writes again", "presses Retry"])("goes on in the same conversation, with one start, when the person %s before that next look", async what => {
    await cutOff(false);
    await giveUp();
    await leaveFiles();
    if (what === "writes again") await t.say("And look at May.");
    else {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session", observedRunId: await cut(), idempotencyKey: randomUUID() });
      expect(retry.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
      // It asks for another look at the files, which ends as the first one did.
      await leaveFiles();
    }
    await pass(2);
    await t.heartbeat.resumeDeferredExecutionReceipts({});
    await ended();
    expect([await t.heard(WORDS), await t.heard("And look at May.")]).toEqual([1, what === "writes again" ? 1 : 0]);
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect([await opened("start"), (await t.turns()).map(turn => turn.before)], "one conversation").toEqual([1, [0, 1]]);
  }, 280_000);

  boxIt.each([["its turn began", turnBegan], ["its turn was cleared to go to the model", async () => { await t.db.update(heartbeatRuns)
    .set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"firstTurnDispatchCommitted":true}'::jsonb` }).where(eq(heartbeatRuns.id, await cut())); }],
  ] as const)("goes on from the last save in a new conversation when it is on record that %s, and answers the message once", async (_what, record) => {
    await cutOff(false);
    await giveUp();
    await record();
    await refuseFiles();
    for (let again = 0; again < 3; again++) await pass();
    expect(await t.heard(WORDS)).toBe(1);
    expect((await task()).status).not.toBe("blocked");
    expect([await opened("start"), await opened("resume")], "a conversation that may lack a turn is not opened again").toEqual([2, 0]);
  }, 280_000);

  boxIt.each(["never had a turn", "had begun its turn"])("control: waits when a person blocked the task again in the meantime, and the start %s", async start => {
    await cutOff(false);
    await giveUp();
    if (start.startsWith("had")) await turnBegan();
    for (const status of ["todo", "blocked"] as const) await issueService(t.db).update(t.issueId, { status, actorUserId: t.owner });
    await (start.startsWith("had") ? refuseFiles() : leaveFiles());
    for (let again = 0; again < 3; again++) await pass();
    expect((await task()).status).toBe("blocked");
    expect(await t.heard(WORDS)).toBe(0);
  }, 280_000);
});
