// Fork: a start wakes the conversation's sandbox, and the provider gives no answer as the server asks it for the Runner's
// address. No Runner was launched, so nothing was touched. The run's own next try goes on in the same conversation once the
// provider answers; when the run ends before that, the next start does. When a Runner may have been launched, that rule doesn't hold.
// Real queue, worker, PostgreSQL, object store, executor and Runner, and a real second server process that is killed; only the
// sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, isNotNull, TransactionRollbackError } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, authUsers, companyMemberships, executionWorkspaces, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { recordedBefore } from "../../__tests__/helpers/recorded-before.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { issueService } from "../issues.js";
import { releaseUnchangedRemoteWorkspaceWriterById } from "../remote-workspace-unchanged-release.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { attachmentNeverLeft } from "./undelivered-attachment.fork.js";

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
    }).catch(error => { if (!(error instanceof TransactionRollbackError)) throw error; });
    return released != null;
  }

  type Manager = { call: (plugin: string, method: string, params: { args?: string[] }) => Promise<unknown> };
  /** While it is silent, the provider gives no answer to the question for the Runner's address. */
  function silentProvider(words: string) {
    const manager = t.pluginWorkerManager as unknown as Manager, call = manager.call;
    const provider = { silent: true, asked: 0, launches: 0 };
    manager.call = async (plugin, method, params) => {
      if (method === "environmentExecute" && params.args?.[2] === "paperclip-runner-launch") provider.launches++;
      if (provider.silent && method === "environmentRunnerIngressEndpoint") {
        provider.asked++;
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: words });
      }
      return call(plugin, method, params);
    };
    return provider;
  }

  const claimOf = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;

  /** The provider stays silent for every try of the run, until it is over. Between two tries nobody may say that it had no
   * Runner, nor hand the folder on. Every look is kept: a later one can't hide an earlier one. */
  async function runEndsWithoutRunner(provider: { asked: number; launches: number }) {
    const fallen = (await t.runs())[1]!, betweenTries: { saidNone: boolean; letGo: boolean }[] = [];
    const ends = Date.now() + 180_000;
    while ((await claimOf(fallen.id)).phase !== "terminal_failure" && Date.now() < ends) {
      if ((await claimOf(fallen.id)).phase === "retryable_failure") betweenTries.push({
        saidNone: await attachmentNeverLeft(t.db, { companyId: t.companyId, runId: fallen.id }), letGo: await folderIsLetGo(fallen.id) });
      await pass();
    }
    expect((await t.runs())[1]).toMatchObject({ status: "failed", nativeSessionId: fallen.nativeSessionId });
    expect(provider.launches, "no Runner was launched").toBe(0);
    expect(betweenTries.length, "seen between two tries").toBeGreaterThan(0);
    expect(betweenTries.filter(look => look.saidNone || look.letGo), "nothing is decided between two tries").toEqual([]);
    return fallen;
  }

  const starts = [
    ["a command gets no answer, a person wrote", NO_ANSWER, false], ["a file isn't taken, a person wrote", NOT_TAKEN, false],
    ["a file isn't taken, an agent wrote", NOT_TAKEN, true],
  ] as const;

  /** What was said is heard once, in the one conversation, which knows its first turn, and in the same sandbox. */
  async function wentOnInTheSameConversation(heard: string[]) {
    for (const words of heard) expect(await t.heard(words), `heard once: ${words}`).toBe(1);
    const [opened, ...later] = await t.opens();
    expect(later, "the same conversation goes on").toEqual([{ event: "resume", thread: opened!.thread }]);
    expect((await t.turns()).map(turn => turn.before), "the second turn knows the first").toEqual([0, 1]);
    expect(t.boxes.size, "in the same sandbox").toBe(1);
  }

  boxIt.each(starts)("once the provider answers again, the same run goes on in the same conversation: %s", async (_, words, byAgent) => {
    const first = await answeredAndAsleep(), provider = silentProvider(words);
    await (byAgent ? agentWrites() : t.say(WORDS));
    expect((await t.drain())[1]!.error).toContain(words);
    expect(provider.launches, "the first try launched no Runner").toBe(0);
    provider.silent = false;
    await expect.poll(async () => { await pass(); return t.heard(WORDS); }, { timeout: 120_000, interval: 100 }).toBe(1);
    const runs = await t.drain();
    expect(runs.map(run => [run.status, run.nativeSessionId]), "no other start was needed").toEqual(Array(2).fill(["succeeded", first.nativeSessionId]));
    expect(provider.launches, "one Runner").toBe(1);
    await wentOnInTheSameConversation([WORDS]);
  }, 600_000);

  boxIt.each(starts)("after a run that ended without a Runner, the next start goes on in the same conversation: %s", async (_, words, byAgent) => {
    const first = await answeredAndAsleep(), provider = silentProvider(words);
    await (byAgent ? agentWrites() : t.say(WORDS));
    await t.drain();
    const fallen = await runEndsWithoutRunner(provider);
    expect(await attachmentNeverLeft(t.db, { companyId: t.companyId, runId: fallen.id }), "now it is certain").toBe(true);
    provider.silent = false;
    const stillThere = await recordedBefore(t);
    // After an agent's words a person writes as well, before the server starts again.
    const heard = byAgent ? [WORDS, NEXT] : [WORDS];
    if (byAgent) await t.say(NEXT);
    let minutes = 0;
    await expect.poll(async () => { await pass(Math.min(++minutes, 20)); return t.heard(heard.at(-1)!); }, { timeout: 240_000, interval: 250 }).toBe(1);
    const runs = await t.drain();
    expect(runs.map(run => [run.status, run.nativeSessionId]), "one start more, and it is the one that answers")
      .toEqual(["succeeded", "failed", "succeeded"].map(status => [status, first.nativeSessionId]));
    await wentOnInTheSameConversation(heard);
    await stillThere();
  }, 600_000);

  boxIt.each(["answers", "stays silent until the run is over"] as const)("a server is killed after it launched a Runner and before it wrote down which, and the provider %s: no start takes that Runner for one that never was", async provider => {
    await answeredAndAsleep();
    t.provider.stopsAtRelease = true;
    const other = await t.otherServer(), box = [...t.boxes.values()][0]!;
    const manager = t.pluginWorkerManager as unknown as Manager, call = manager.call;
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
    const claim = () => claimOf(cutOff.id), stillThere = await recordedBefore(t);
    // While that Runner lives, the server must never say that this start had none, nor hand the folder on.
    const saidNone: string[] = [];
    let minute = 0;
    const work = async () => {
      const later = new Date(Date.now() + ++minute * 60_000);
      if (minute === 3) await t.db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(0) })
        .where(and(eq(nativeRunFinalizations.runId, cutOff.id), isNotNull(nativeRunFinalizations.leaseOwner)));
      const none = await attachmentNeverLeft(t.db, { companyId: t.companyId, runId: cutOff.id }), letGo = await folderIsLetGo(cutOff.id);
      if (box.runners() && (none || letGo)) saidNone.push(`${(await claim()).phase}: ${none ? "no Runner" : ""} ${letGo ? "folder let go" : ""}`);
      await reconcileAbandonedExecutionControl(t.db, later);
      await pass(minute);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
    };
    if (silent) {
      await expect.poll(async () => { await work(); return (await claim()).phase; }, { timeout: 180_000, interval: 100 }).toBe("terminal_failure");
      await work();
      expect(box.runners(), "the run is over, and its Runner still lives").toBe(1);
      silent = false;
    }
    await expect.poll(async () => { await work(); return t.heard(WORDS); }, { timeout: 180_000, interval: 250 }).toBe(1);
    // An answering provider leads the same run back to its own Runner. After a run that is over, nobody can tell what its Runner
    // did, so the saved conversation isn't taken for untouched.
    const [opened, ...later] = await t.opens();
    expect(later).toEqual([provider === "answers" ? { event: "resume", thread: opened!.thread }
      : { event: "start", thread: expect.not.stringMatching(opened!.thread) }]);
    expect((await t.runs()).map(run => run.status)).toEqual(provider === "answers" ? ["succeeded", "succeeded"] : ["succeeded", "failed", "succeeded"]);
    await stillThere();
    expect(saidNone, "nobody says that this start had no Runner").toEqual([]);
    expect(most, "never one Runner beside another").toBe(1);
  }, 600_000);

  boxIt.each(["such a start", "a good turn"] as const)("another person's next message goes where it goes on any task, after %s", async after => {
    const first = await answeredAndAsleep();
    if (after === "such a start") {
      const provider = silentProvider(NO_ANSWER);
      await t.say(WORDS);
      await t.drain();
      await runEndsWithoutRunner(provider);
      provider.silent = false;
    } else {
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
    // A message that comes while the owner's own is being answered goes into that running turn, as on any task.
    const steeredIn = async () => (await t.steers()).filter(steer => steer.text!.includes(NEXT)).length;
    await expect.poll(async () => { await pass(Math.min(++minutes, 20)); return await t.heard(NEXT) + await steeredIn(); }, { timeout: 240_000, interval: 250 }).toBe(1);
    const runs = await t.drain();
    // After such a start its own message is answered first, for the one who wrote it. Then comes the other person's, in a run that
    // acts for them; or theirs joins the first one's turn, and that run acts for them from then on. Both go on in the same conversation, as after a good turn.
    const turns = after === "such a start" && !await steeredIn() ? [t.owner, t.owner, another] : [t.owner, another];
    const answered = runs.filter(run => run.status === "succeeded");
    expect(answered.map(run => run.responsibleUserId), "each run acts for the one who wrote").toEqual(turns);
    expect(runs.map(run => run.nativeSessionId)).toEqual(runs.map(() => first.nativeSessionId));
    const [opened, ...later] = await t.opens();
    expect(later.length).toBeGreaterThan(0);
    expect(later, "the same conversation goes on").toEqual(later.map(() => ({ event: "resume", thread: opened!.thread })));
    expect((await t.turns()).map(turn => turn.before), "each turn knows the ones before").toEqual(turns.map((_, turn) => turn));
    expect(await t.heard(WORDS)).toBe(after === "such a start" ? 1 : 0);
    expect(await t.heard(NEXT) + await steeredIn(), "heard once").toBe(1);
  }, 600_000);
});
