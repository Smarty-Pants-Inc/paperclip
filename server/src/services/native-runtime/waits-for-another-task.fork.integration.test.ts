// Fork: a message starts a run also on a task that is Blocked because it waits for other tasks. When that run fails before
// its turn, the server goes on by itself once those tasks are done. It took the older wait for somebody's decision, and
// nothing but a person could move the task. A decision that somebody makes after that message still counts, whatever the
// other tasks do. Real queue, worker, PostgreSQL, executor and Runner; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, heartbeatRuns, issueComments, issueRelations, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a failed start on a task that waits for another task", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  async function pass(minutes = 0) {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }
  /** The server's own work, its clock moved on by five minutes each time, until its last look at the failed run says this. */
  async function until(kind: string) {
    for (let minutes = 0; !(await checks()).some(check => check?.kind === kind); minutes += 5) await pass(minutes);
  }
  /** The server has looked at the failed run, and waits for the other task. */
  async function waiting() {
    await until("dependency_wait");
    expect(await t.runs(), "nothing starts while the other task is open").toHaveLength(2);
    expect(await checks()).toContainEqual(expect.objectContaining({ kind: "dependency_wait" }));
  }
  /** The run after the failed one has come to its end. The provider's minute after a refusal is over. No limit but the test's own. */
  async function nextRun() {
    for (;;) {
      const run = (await pass(2))[2];
      if (run?.finishedAt) return run;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  }
  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const checks = async () => (await t.holds()).map(hold => hold.evidence.freshContinuationCheck as { kind: string; reason: string | null } | undefined);

  /** Who wrote, or the person that the agent's run worked for when it wrote. */
  type Author = "person" | "agent for the same person" | "agent for another person" | "agent for nobody known" | "agent without a run"
    | "agent for the same person, whose run went on for another";
  async function write(author: Author) {
    if (author === "person") {
      return (await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: WORDS, authorType: "user", authorUserId: t.owner }).returning())[0]!;
    }
    const agentId = randomUUID(), runId = randomUUID(), another = randomUUID();
    await t.db.insert(authUsers).values({ id: another, name: "Somebody", email: `${another}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(agents).values({ id: agentId, companyId: t.companyId, name: `Colleague ${agentId}`, role: "engineer", status: "active",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await t.db.insert(heartbeatRuns).values({ id: runId, companyId: t.companyId, agentId, status: "running", startedAt: new Date(),
      responsibleUserId: author === "agent for another person" ? another : author === "agent for nobody known" ? null : t.owner });
    const comment = await issueService(t.db).addComment(t.issueId, WORDS,
      { agentId, ...(author === "agent without a run" ? { onBehalfOfUserId: t.owner } : { runId }) });
    await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(),
      ...(author.endsWith("for another") ? { responsibleUserId: another } : {}) }).where(eq(heartbeatRuns.id, runId));
    return comment;
  }

  /** The task waits for another one. Somebody writes, and the provider refuses a transfer of that run before its turn. */
  async function failedStart(authors: readonly Author[] = ["person"]) {
    const otherTask = randomUUID();
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    await t.db.insert(issues).values({ id: otherTask, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: otherTask, relatedIssueId: t.issueId, type: "blocks" });
    await issueService(t.db).update(t.issueId, { status: "blocked" });
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/");
    const comments = [];
    for (const author of authors) comments.push(await write(author));
    const last = comments.at(-1)!, ids = comments.map(comment => comment.id);
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      ...(last.authorAgentId ? { requestedByActorType: "agent", requestedByActorId: last.authorAgentId } : { requestedByActorType: "user", requestedByActorId: t.owner }),
      payload: { issueId: t.issueId, commentId: last.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: last.id, ...(ids.length > 1 ? { wakeCommentIds: ids } : {}),
        source: "issue.comment", wakeReason: "issue_commented", refreshTools: true } });
    const failed = (await t.drain())[1]!;
    expect(failed).toMatchObject({ status: "failed", nativeSessionId: first!.nativeSessionId });
    expect(failed.error).toContain("the transfer was refused");
    expect(await t.heard(WORDS), "no turn began").toBe(0);
    expect(await task()).toMatchObject({ status: "blocked" });
    t.provider.refuse = () => false;
    return { first: first!, failed, otherTask };
  }
  /** The other task is finished, and its end wakes this one as the server's routes do. */
  async function finish(otherTask: string) {
    await issueService(t.db).update(otherTask, { status: "done" });
    await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId });
  }

  // An agent's comment stays with the conversation whoever its run worked for: the failed start was let in with it, for this same person.
  boxIt.each([["person", ["person"]], ["agent for the same person", ["agent for the same person"]],
    ["agent for the same person, whose run went on for another", ["agent for the same person, whose run went on for another"]],
    ["agent for another person", ["agent for another person"]], ["agent for nobody known", ["agent for nobody known"]],
    ["agent for the same person, next to one for another", ["agent for another person", "agent for the same person"]],
  ] as const)("is taken up again by the server when the other task is done, in the same conversation: %s", async (_, authors) => {
    const { first, otherTask } = await failedStart(authors);
    await waiting();
    await finish(otherTask);
    expect(await nextRun()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect((await task()).status).not.toBe("blocked");
    await pass(65);
    expect(await t.runs(), "once").toHaveLength(3);
  }, 300_000);

  boxIt("is answered in a new conversation when the failed start carried an agent's comment without a run on record", async () => {
    const { first, otherTask } = await failedStart(["agent without a run"]);
    await waiting();
    await finish(otherTask);
    const run = await nextRun();
    expect(run.status, run.error ?? "answer").toBe("succeeded");
    expect(run.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  const say = (change: Record<string, unknown>) => issueService(t.db).update(t.issueId, { ...change, actorUserId: t.owner } as never);
  const openAndBlock = async () => { await say({ status: "todo" }); await say({ status: "blocked" }); };
  // While the status is Blocked already, saying so again changes neither the status nor the time of the block.
  const blockAgain = () => say({ status: "blocked" });
  // Nor does an action that somebody enters on the task: what else it waits for.
  const unblockDescriptor = { owner: "board", action: "Wait for the bank." };
  const enterAction = () => say({ unblockDescriptor });

  boxIt.each([
    ["sets it to Blocked after the other task was done", "after", openAndBlock],
    ["sets it to Blocked before the other task is done", "before", openAndBlock],
    ["says Blocked once more after the other task was done", "after", blockAgain],
    ["says Blocked once more before the other task is done", "before", blockAgain],
    ["enters another action after the other task was done", "after", enterAction],
    ["enters another action before the other task is done", "before", enterAction],
    ["enters another action beside the task that it waits for", "before", (otherTask: string) => say({ status: "blocked", blockedByIssueIds: [otherTask], unblockDescriptor })],
    ["enters another action, and then names the task that it waits for", "before", async (otherTask: string) => { await enterAction(); await say({ status: "blocked", blockedByIssueIds: [otherTask] }); }],
  ] as const)("stays where it is when a person %s", async (_, when, decide: (otherTask: string) => Promise<unknown>) => {
    const { failed, otherTask } = await failedStart();
    if (when === "before") {
      await waiting();
      await decide(otherTask);
      await finish(otherTask);
    } else {
      await issueService(t.db).update(otherTask, { status: "done" });
      await decide(otherTask);
      await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId });
    }
    await until("person_owned");
    for (const minutes of [0, 0, 1, 5, 65]) await pass(minutes);
    expect(await t.runs()).toHaveLength(2);
    expect(await checks()).toContainEqual(expect.objectContaining({ kind: "person_owned", reason: "blocked_by_another_decision" }));
    expect(await task()).toMatchObject({ status: "blocked" });
    expect(await t.db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${t.issueId}
      and ${agentWakeupRequests.status} in ('queued', 'claimed') and ${agentWakeupRequests.runId} is distinct from ${failed.id}`)).toEqual([]);
  }, 300_000);

  boxIt.each([
    ["a person says Blocked once more and names the task that it waits for", (otherTask: string) => say({ status: "blocked", blockedByIssueIds: [otherTask] })],
    ["a person enters another action and takes it back", async () => { await enterAction(); await say({ unblockDescriptor: null }); }],
    ["the agent itself has entered an action", () => issueService(t.db).update(t.issueId, { actorAgentId: t.agentId,
      unblockDescriptor: { owner: { agentId: t.agentId }, action: "Wait for March." } } as never)],
  ] as const)("goes on when %s", async (_, decide: (otherTask: string) => Promise<unknown>) => {
    const { otherTask } = await failedStart();
    await waiting();
    await decide(otherTask);
    await pass(65);
    expect(await t.runs()).toHaveLength(2);
    expect(await checks()).toContainEqual(expect.objectContaining({ kind: "dependency_wait" }));
    await finish(otherTask);
    expect(await nextRun()).toMatchObject({ status: "succeeded" });
    expect(await t.heard(WORDS)).toBe(1);
    await pass(65);
    expect(await t.runs(), "once").toHaveLength(3);
  }, 300_000);
});
