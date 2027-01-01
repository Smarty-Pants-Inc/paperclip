// Fork: a start has put the last Runner's state aside, and then the step that asks for the way to the new Runner breaks off: an upload in the sandbox fails,
// or a command there gives no answer. No Runner is started, and the run's own next tries meet the same. The server then plans a
// further start by itself. A person can press or write before it comes. Their Retry can need a folder of its own, for example because another task uses this one. The saved conversation can't be opened in another folder, so Retry has to begin a new
// one, and not to fall over the saved one. Real queue, worker, PostgreSQL, executor, Runner and archive scripts; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, ne } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, agentTaskSessions, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", NEXT = "Check May as well.";
const BREAKS = {
  "an upload failed": "Boat Pi history staging requires private Boat file PUT to preserve the pre-created 0600 file.",
  "a command gave no answer": "Boat command result_unconfirmed, evidence=unknown (possibly ran).",
} as const;

describeEmbeddedPostgres("a start that fell before any Runner was there", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  /** The further tries of a start that fell, with their waits already over. */
  async function ownTries() {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
  }
  /** The server's own periodic work. */
  async function pass(minutes = 0) {
    await ownTries();
    await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }
  const ended = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]?.phase === "terminal_failure";

  /** One good turn, closed and saved. The person's next message begins a start, and that one falls for good. */
  async function fallenStart(how: keyof typeof BREAKS) {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1 });
    // It lasts until the server gives this start up. Once it is over, a further try of the same start goes on by itself.
    let over = false;
    t.provider.before = async method => {
      if (method !== "environmentRunnerIngressEndpoint" || over) return;
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: BREAKS[how] });
    };
    await t.say(WORDS);
    const fallen = (await t.drain())[1]!;
    expect(fallen.error).toContain(BREAKS[how]);
    for (let n = 0; n < 12 && !await ended(fallen.id); n++) await ownTries();
    over = true;
    expect(await ended(fallen.id), JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode, run.error?.slice(0, 200)]))).toBe(true);
    expect((await t.runs())[1]).toMatchObject({ status: "failed" });
    expect(await t.runs()).toHaveLength(2);
    expect(await t.heard(WORDS)).toBe(0);
    const [pointer] = await t.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, t.agentId));
    expect(pointer!.lastRunId, "the good turn stays the conversation's last run").toBe(first!.id);
    return first!;
  }

  async function next(begin: () => Promise<unknown>) {
    const before = (await t.runs()).length;
    await begin();
    for (let minutes = 0; minutes < 60 && (await t.drain()).length === before; minutes += 5) await pass(minutes);
    return (await t.drain()).at(-1)!;
  }

  boxIt.each(Object.keys(BREAKS) as (keyof typeof BREAKS)[])("Retry that has to leave the folder is answered in a new conversation: %s", async how => {
    await fallenStart(how);
    const [own] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    expect(own!.executionWorkspaceId).toBeTruthy();
    await t.db.insert(issues).values({ companyId: t.companyId, title: "Another task in this folder", status: "done", priority: "medium", createdByUserId: t.owner,
      responsibleUserId: t.owner, executionWorkspaceId: own!.executionWorkspaceId });
    const last = await next(async () => {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
        observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      expect(retry.accepted).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    });
    expect(last, last.error ?? "Retry").toMatchObject({ status: "succeeded" });
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 400_000);

  // A message stays in the folder, and with it in the conversation. That is so without this change, and stays so.
  boxIt.each(Object.keys(BREAKS) as (keyof typeof BREAKS)[])("a message goes on in the same conversation: %s", async how => {
    const first = await fallenStart(how), last = await next(() => t.say(NEXT)), [opened] = await t.opens();
    expect(last, last.error ?? "next start").toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect(await t.opens()).toEqual([opened, { event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before), "the turns the model already knew").toEqual([0, 1]);
    expect([await t.heard(WORDS), await t.heard(NEXT)]).toEqual([1, 1]);
  }, 400_000);
});
