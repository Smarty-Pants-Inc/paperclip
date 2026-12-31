// Fork: a start wakes the conversation's sandbox, and the provider gives no answer as the server asks it for the Runner's
// address. No Runner was launched, so nothing was touched. The run's own further tries look for a Runner that never was and
// are refused; the next start goes on in the same conversation. When a Runner may have been launched, that rule doesn't hold.
// Real queue, worker, PostgreSQL, object store, executor and Runner, and a real second server process that is killed; only the
// sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, isNotNull } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, authUsers, companyMemberships, executionWorkspaces, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { issueService } from "../issues.js";
import { releaseUnchangedRemoteWorkspaceWriterById } from "../remote-workspace-unchanged-release.js";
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

  /** One answered message. The idle session closes in order and is saved. Then its sandbox falls asleep; the next start wakes it. */
  async function answeredAndAsleep() {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .map(row => row.status), { timeout: 60_000 }).toContain("current");
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    for (const box of t.boxes.values()) box.halt();
    return first!;
  }

  /** Would the server hand the task's folder to another task now? Nothing is changed by the question. */
  async function folderIsLetGo(runId: string) {
    const [workspace] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId));
    let released: unknown;
    await t.db.transaction(async tx => {
      released = await releaseUnchangedRemoteWorkspaceWriterById(tx, { companyId: t.companyId, workspaceId: workspace!.id, runId });
      tx.rollback();
    }).catch(() => undefined);
    return released != null;
  }

  boxIt.each([
    ["a command gets no answer, a person wrote", NO_ANSWER, false], ["a file isn't taken, a person wrote", NOT_TAKEN, false],
    ["a file isn't taken, an agent wrote, and a person writes before the server starts again", NOT_TAKEN, true],
  ] as const)("the next start goes on in the same conversation: %s", async (_, words, again) => {
    const first = await answeredAndAsleep();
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
    await expect.poll(async () => {
      const run = (await pass())[1]!, [claim] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
      if (claim!.phase === "retryable_failure") expect(await folderIsLetGo(run.id), "the run's next try is still due").toBe(false);
      return run;
    }, { timeout: 120_000, interval: 100 })
      .toMatchObject({ status: "failed", error: "runner_state_identity_mismatch: authority_indeterminate", nativeSessionId: first.nativeSessionId });
    expect({ asked, launches }, "no Runner was launched").toEqual({ asked: 1, launches: 0 });
    if (again) await t.say(NEXT);
    let minutes = 0;
    await expect.poll(async () => { await pass(Math.min(++minutes, 20)); return t.heard(again ? NEXT : WORDS); }, { timeout: 240_000, interval: 250 }).toBe(1);
    expect(await t.heard(WORDS), "heard once").toBe(1);
    const runs = await t.drain();
    expect(runs.map(run => run.status), "one start more, and it is the one that answers").toEqual(["succeeded", "failed", "succeeded"]);
    expect(runs[2]!.nativeSessionId).toBe(first.nativeSessionId);
    const [opened, ...later] = await t.opens();
    expect(later, "the same conversation goes on").toEqual([{ event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before), "the second turn knows the first").toEqual([0, 1]);
    expect(t.boxes.size, "in the same sandbox").toBe(1);
  }, 600_000);

  boxIt.each(["answers", "stays silent until the run is over"] as const)("a server is killed after it launched a Runner and before it wrote down which, and the provider %s: no start takes that Runner for one that never was", async provider => {
    const first = await answeredAndAsleep();
    t.provider.stopsAtRelease = true;
    const other = await t.otherServer(), box = [...t.boxes.values()][0]!;
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: { args?: string[] }) => Promise<unknown> };
    const call = manager.call;
    let launched = 0, most = 0, silent = false;
    manager.call = async (plugin, method, params) => {
      if (silent) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: NO_ANSWER });
      const answer = await call(plugin, method, params);
      most = Math.max(most, box.runners());
      if (method !== "environmentExecute" || params.args?.[2] !== "paperclip-runner-launch" || launched++) return answer;
      other.child.kill("SIGKILL");
      silent = provider !== "answers";
      return new Promise(() => undefined);
    };
    void t.say(WORDS, { refreshTools: true }, other.wakeup).catch(() => undefined);
    await expect.poll(() => launched, { timeout: 60_000, message: "the Runner was launched" }).toBe(1);
    await expect.poll(() => box.runners(), { timeout: 30_000, message: "and it runs" }).toBe(1);
    const cutOff = (await t.runs()).at(-1)!;
    const claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, cutOff.id)))[0]!;
    // While that Runner lives, the server must never say that this start had none, nor hand the folder on.
    const file = "./undelivered-attachment.fork.js";
    const neverLeft = await import(file).then(m => m.attachmentNeverLeft as (db: unknown, run: { companyId: string; runId: string }) => Promise<boolean>, () => null);
    const saidNone: string[] = [];
    let minute = 0;
    const work = async () => {
      const later = new Date(Date.now() + ++minute * 60_000);
      if (minute === 3) await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) })
        .where(and(eq(nativeRunFinalizations.runId, cutOff.id), isNotNull(nativeRunFinalizations.leaseOwner)));
      const none = await neverLeft?.(t.db, { companyId: t.companyId, runId: cutOff.id }), letGo = await folderIsLetGo(cutOff.id);
      if (box.runners() && (none || letGo)) saidNone.push(`${(await claim()).phase}: ${none ? "no Runner" : ""} ${letGo ? "folder let go" : ""}`);
      await reconcileAbandonedExecutionControl(t.db, later);
      await pass(minute);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
    };
    const state = async (at: string) => process.stdout.write(`PROBE killed ${at} ${JSON.stringify({ provider, alive: box.runners(), most, launched, saidNone: [...new Set(saidNone)], phase: (await claim()).phase, detail: (await claim()).failureDetail,
      runs: (await t.runs()).map(r => [r.status, r.errorCode, r.error?.slice(0, 90), r.nativeSessionId === first.nativeSessionId]), opens: await t.opens(), before: (await t.turns()).map(x => x.before) })}\n`);
    if (silent) {
      await expect.poll(async () => { await work(); return (await claim()).phase; }, { timeout: 180_000, interval: 100 }).toBe("terminal_failure").catch(async error => { await state("stuck"); throw error; });
      await work();
      await state("over");
      silent = false;
    }
    const heard = await expect.poll(async () => { await work(); return t.heard(WORDS); }, { timeout: 180_000, interval: 250 }).toBe(1).then(() => true, () => false);
    await state(heard ? "heard" : "waits");
    expect(saidNone, "nobody says that this start had no Runner").toEqual([]);
    expect(most, "never one Runner beside another").toBe(1);
  }, 600_000);

  boxIt.each(["such a start", "a good turn"] as const)("another person's next message goes where it goes on any task, after %s", async after => {
    const first = await answeredAndAsleep();
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: unknown) => Promise<unknown> };
    const call = manager.call;
    let breaks = true;
    manager.call = async (plugin, method, params) => {
      if (breaks && method === "environmentRunnerIngressEndpoint") throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: NO_ANSWER });
      return call(plugin, method, params);
    };
    if (after === "such a start") {
      await t.say(WORDS);
      await t.drain();
      breaks = false;
      await expect.poll(async () => (await pass())[1]!.error, { timeout: 120_000, interval: 100 }).toBe("runner_state_identity_mismatch: authority_indeterminate");
    } else {
      breaks = false;
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    }
    const another = randomUUID();
    await t.db.insert(authUsers).values({ id: another, name: "Colleague", email: `${another}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "user", principalId: another, status: "active", membershipRole: "member" });
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: another, body: NEXT }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: another,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    let minutes = 0;
    await expect.poll(async () => { await pass(Math.min(++minutes, 20)); return t.heard(NEXT); }, { timeout: 240_000, interval: 250 }).toBe(1);
    const runs = await t.drain();
    // HQ's rule for every start that fell: only the person it acted for gets its conversation by writing. Another person's words
    // begin a new one, unless the server's own recovery had already taken the task up again. After a good turn, all go on.
    const last = runs.at(-1)!, byWords = after === "such a start" && last.contextSnapshot?.explicitUserContinuation != null;
    expect(last.responsibleUserId, "the run acts for the one who wrote").toBe(another);
    expect(last.nativeSessionId === first.nativeSessionId).toBe(!byWords);
    const [opened, ...later] = await t.opens();
    expect(later).toEqual([byWords ? { event: "start", thread: expect.not.stringMatching(opened!.thread) } : { event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, byWords ? 0 : 1]);
    expect(await t.heard(NEXT), "heard once").toBe(1);
  }, 600_000);
});
