// Fork: a start wakes the conversation's sandbox, and the provider gives no answer as the server asks it for the Runner's
// address. No Runner was launched, so nothing was touched. The run's own further tries look for a Runner that never was and
// are refused; the next start goes on in the same conversation. Real queue, worker, PostgreSQL, object store, executor and
// Runner; only the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", NEXT = "Check June as well.";
/** The provider's words for a command that it can't confirm, and for a file that it didn't take. */
const NO_ANSWER = "Boat command result_unconfirmed, evidence=unknown (possibly ran).";
const NOT_TAKEN = "Boat Pi history staging requires private Boat file PUT to preserve the pre-created 0600 file.";

describeEmbeddedPostgres("a start that breaks off before it has a Runner", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    t.provider.bootsAnew = true;
  });
  afterEach(async () => { await t?.close(); }, 180_000);

  /** The server's own work, its clock moved on. The wait before the run's next try is over. */
  async function pass(minutes = 0) {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    const later = new Date(Date.now() + minutes * 60_000);
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    return t.drain();
  }

  /** Another agent writes, in a run that works for the same person. */
  async function agentWrites() {
    const agentId = randomUUID(), runId = randomUUID();
    await t.db.insert(agents).values({ id: agentId, companyId: t.companyId, name: `Colleague ${agentId}`, role: "engineer", status: "active",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await t.db.insert(heartbeatRuns).values({ id: runId, companyId: t.companyId, agentId, status: "running", startedAt: new Date(), responsibleUserId: t.owner });
    // The words reopen the finished task, as the board's own route does.
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const comment = await issueService(t.db).addComment(t.issueId, WORDS, { agentId, runId });
    await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: agentId,
      payload: { issueId: t.issueId, commentId: comment.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }

  boxIt.each([
    ["a command gets no answer, a person wrote", NO_ANSWER, false], ["a file isn't taken, a person wrote", NOT_TAKEN, false],
    ["a file isn't taken, an agent wrote, and a person writes before the server starts again", NOT_TAKEN, true],
  ] as const)("the next start goes on in the same conversation: %s", async (_, words, again) => {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .map(row => row.status), { timeout: 60_000 }).toContain("current");
    // The idle session closes in order and is saved. Then its sandbox falls asleep, and the next start wakes it.
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    for (const box of t.boxes.values()) box.halt();

    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: { args?: string[] }) => Promise<unknown> };
    const call = manager.call;
    let breaks = true, asked = 0, launches = 0;
    manager.call = async (plugin, method, params) => {
      if (method === "environmentExecute" && params.args?.[2] === "paperclip-runner-launch") launches++;
      if (breaks && method === "environmentRunnerIngressEndpoint") {
        asked++;
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: words });
      }
      return call(plugin, method, params);
    };
    if (again) await agentWrites();
    else await t.say(WORDS);
    expect((await t.drain())[1]!.error).toContain(words);
    breaks = false;
    // Only the first try meets the silent provider. The run's own further tries are refused, and none launches a Runner.
    await expect.poll(async () => (await pass())[1], { timeout: 120_000, interval: 100 })
      .toMatchObject({ status: "failed", error: "runner_state_identity_mismatch: authority_indeterminate", nativeSessionId: first!.nativeSessionId });
    expect({ asked, launches }, "no Runner was launched").toEqual({ asked: 1, launches: 0 });
    if (again) await t.say(NEXT);
    let minutes = 0;
    await expect.poll(async () => { await pass(Math.min(++minutes, 20)); return t.heard(again ? NEXT : WORDS); }, { timeout: 240_000, interval: 250 }).toBe(1);
    expect(await t.heard(WORDS), "heard once").toBe(1);
    const runs = await t.drain();
    expect(runs.map(run => run.status), "one start more, and it is the one that answers").toEqual(["succeeded", "failed", "succeeded"]);
    expect(runs[2]!.nativeSessionId).toBe(first!.nativeSessionId);
    const [opened, ...later] = await t.opens();
    expect(later, "the same conversation goes on").toEqual([{ event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before), "the second turn knows the first").toEqual([0, 1]);
    expect(t.boxes.size, "in the same sandbox").toBe(1);
  }, 600_000);
});
