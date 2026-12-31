import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, heartbeatRuns, issues } from "@paperclipai/db";
import { heartbeatService } from "../../services/heartbeat.js";
import { openQueue, twoTasks, type taskWritesDatabase } from "./task-writes.fork.js";

/**
 * Two tasks of one agent. A run of it is at work on task Y; nothing runs on task X. Both agents may run one at a time, and a run on a third task has
 * that place: a run that a message starts waits until `opens` gives them more places, as `heard` does. X's runs are programs that end at once, and a message counts as heard when a run that carries it has ended well.
 */
export async function waitingMessages(database: Awaited<ReturnType<typeof taskWritesDatabase>>) {
  const { db } = database, t = await twoTasks(db), heartbeat = heartbeatService(db);
  const places = (maxConcurrentRuns: number) => db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns } } }).where(eq(agents.companyId, t.companyId));
  await places(1);
  for (const agentId of [t.worker, t.colleague]) {
    const [elsewhere] = await db.insert(issues).values({ companyId: t.companyId, title: "Elsewhere", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: t.person }).returning();
    const busy = await t.run(elsewhere!.id, { agentId, runtimeMode: "native", nativeIssueId: elsewhere!.id });
    await t.enter(elsewhere!.id, { checkoutRunId: busy, executionRunId: busy });
  }
  /** Opens the queue: the agents get more places. Returns what closes it again. */
  const opens = async (more = 5) => {
    await places(more);
    const end = await openQueue(database, heartbeat);
    return async () => { await end(); await places(1); };
  };
  const post = async (server: Parameters<typeof request>[0], body: string) => {
    const answer = await request(server).post(`/api/issues/${t.x}/comments`).send({ body });
    expect(answer.status, JSON.stringify(answer.body)).toBe(201);
    return answer.body.id as string;
  };
  const carrying = async (commentId: string) => (await t.wakesOf()).filter(wake => JSON.stringify(wake.payload ?? {}).includes(commentId));
  /** The person writes into X. Returns once the server has saved what is to become of it. */
  const personWrites = async (body = "Please wait, April is missing.") => {
    const id = await post(t.asPerson(), body);
    await expect.poll(async () => (await carrying(id)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
    return id;
  };
  /** Another agent of the company writes into X, and its words wait there. */
  const agentWrites = async () => {
    const id = await post(t.as(await t.run(null, { agentId: t.colleague }), t.colleague), "The list for April is in the folder.");
    await expect.poll(async () => (await carrying(id)).length, { timeout: 20_000, interval: 50 }).toBeGreaterThan(0);
    return id;
  };
  const sets = (server: Parameters<typeof request>[0], status: string) => request(server).patch(`/api/issues/${t.x}`).send({ status });
  /** The runs that bring these words or this card to the agent. That a run could read them in the task's history doesn't count. */
  const runsWith = async (id: string) => (await t.runsOf(t.x)).filter(({ contextSnapshot }) => {
    const { wakeCommentIds, wakeCommentId, commentId, interactionId, annotationCommentId } = contextSnapshot ?? {};
    return [wakeCommentId, commentId, interactionId, annotationCommentId, ...(Array.isArray(wakeCommentIds) ? wakeCommentIds : [])].includes(id);
  });
  /** Which agents' runs have heard these words, each as often as it did. The program of a run answers nothing, so the server asks it once more: that isn't a second hearing. */
  const hearers = async (commentId: string) => (await runsWith(commentId)).filter(run => run.startedAt && run.status === "succeeded"
    && !["missing_issue_comment", "issue_disposition_repair"].includes(String(run.contextSnapshot?.wakeReason))).map(run => run.agentId);
  const end = (runId: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  /** The server books a follow-up of its own after a run that ends without a report. It is no person's message, and is taken away. */
  const dropFollowUps = () => db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
    .where(and(eq(heartbeatRuns.issueId, t.x), eq(heartbeatRuns.status, "queued")));
  /** The sweeps of a server work. Whether a run hears these words, within `ms`. */
  const listens = async (commentId: string, ms: number) => {
    let is = false;
    for (const until = Date.now() + ms; !is && Date.now() < until;) {
      await heartbeat.sweepStaleIssueLocks({ companyId: t.companyId });
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId });
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      is = (await runsWith(commentId)).some(run => run.status === "succeeded");
      if (!is) await new Promise(resolve => setTimeout(resolve, 250));
    }
    process.stdout.write(`SEEN ${expect.getState().currentTestName}: ${JSON.stringify({ heard: is, x: (await t.task()).status, wakes: (await carrying(commentId)).map(wake => wake.status),
      runs: (await runsWith(commentId)).map(run => `${run.status} ${run.errorCode ?? "-"}`) })}\n`);
    return is;
  };
  const yIsOver = async () => {
    await end(t.yRun);
    await db.update(issues).set({ status: "done", completedAt: new Date(), checkoutRunId: null, executionRunId: null }).where(eq(issues.id, t.y));
  };
  /** Y's run and its task are over, and the queue opens. Whether a run then hears these words. */
  const heard = async (commentId: string, ms = 25_000) => {
    await yIsOver();
    const close = await opens();
    try { return await listens(commentId, ms); } finally { await close(); }
  };
  /** Instead of the row: a run on this task that the server itself starts, a program of `ms`, and that ends by itself. The queue is open from now on. */
  const realRunOn = async (issueId: string, ms: number) => {
    await end(t.yRun);
    await db.update(issues).set({ checkoutRunId: null, executionRunId: null }).where(eq(issues.id, t.y));
    await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", `setTimeout(() => {}, ${ms})`], cwd: process.cwd() } }).where(eq(agents.id, t.worker));
    const close = await opens();
    await heartbeat.wakeup(t.worker, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    const atWork = async () => (await t.runsOf(issueId)).find(run => run.id !== t.yRun && run.status === "running");
    await expect.poll(async () => Boolean(await atWork()), { timeout: 20_000, interval: 50 }).toBe(true);
    const id = (await atWork())!.id;
    return { id, close: async () => { await heartbeat.drainActiveRunExecutions(); await close(); },
      over: () => expect.poll(async () => (await t.runsOf(issueId)).find(run => run.id === id)!.status, { timeout: 30_000, interval: 100 }).toBe("succeeded") };
  };
  return { ...t, db, heartbeat, personWrites, agentWrites, carrying, sets, runsWith, hearers, end, heard, listens, dropFollowUps, realRunOn, yIsOver, opens };
}
