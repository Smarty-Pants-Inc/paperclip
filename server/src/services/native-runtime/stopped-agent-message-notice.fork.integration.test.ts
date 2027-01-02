// Fork: a person stops a run, and another agent has just written to the task. Its comment starts nothing: it waits for the person's next
// message, and one notice on the task says so. Real comment, Stop and delete routes, queue, PostgreSQL, executor, Runner and server workers. The
// provider is a stand-in at its plug-in's RPC edge.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { activityLog, agents, agentWakeupRequests, companyMemberships, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { issueRoutes } from "../../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { upsertParkedAgentMessageNotice, writeDeferredExecutionWait } from "../deferred-execution-wait.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { issueService } from "../issues.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";
import { enqueueWake } from "./status-decision-committer.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Actor = Record<string, unknown>;

const WAITS = "Agent messages waiting for you to write", NONE = "No agent messages waiting";
const ONE = { title: WAITS, tone: "warning", body: "1 message from an agent is waiting. Send a message, and this task's agent reads both." };
const TWO = { title: WAITS, tone: "warning", body: "2 messages from agents are waiting. Send a message, and this task's agent reads them all." };
const NOTHING = { title: NONE, tone: "neutral", body: "No agent messages are waiting for your next message." };
const NOTHING_BLOCKED = { title: NONE, tone: "neutral", body: "No agent messages are waiting for this task to be unblocked." };

describeEmbeddedPostgres("another agent's message after a person's Stop", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  let stopServer = async () => {}, stopListening = () => {};
  /** What the page reads each time the server tells it that the notice was written. */
  let signals: ReturnType<typeof said>[] = [];
  afterEach(async () => {
    stopListening();
    await stopServer();
    await t?.close();
  });

  /** The server's own background work on a task's runs, as index.ts registers it. Nobody presses anything. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const passes = [registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      registerOwnershipReconciliationWork(t.db as never, work, run), heartbeat.registerResidualRecoveryWork(work, run),
      heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
  }

  /** Another agent, at work on something of its own. The first one has hired the task's agent. */
  async function colleague(name = "Lead"): Promise<Actor> {
    const id = randomUUID(), runId = randomUUID(), { companyId } = t;
    await t.db.insert(agents).values({ id, companyId, name, role: "ceo", status: "running", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
    await t.db.insert(companyMemberships).values([{ companyId, principalId: t.owner, principalType: "user", status: "active", membershipRole: "owner" },
      { companyId, principalId: id, principalType: "agent", status: "active", membershipRole: "member" }]).onConflictDoNothing();
    if (name === "Lead") {
      await t.db.update(agents).set({ reportsTo: id }).where(eq(agents.id, t.agentId));
      await t.db.insert(activityLog).values({ companyId, actorType: "agent", actorId: id, agentId: id, action: "agent.created", entityType: "agent", entityId: t.agentId, details: {} });
    }
    await t.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: id, status: "running", invocationSource: "on_demand", startedAt: new Date(),
      responsibleUserId: t.owner, contextSnapshot: {} });
    return { type: "agent", source: "agent_jwt", agentId: id, companyId, companyIds: [companyId], runId, onBehalfOfUserId: t.owner,
      onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] };
  }
  const person = (): Actor => ({ type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
    memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] });

  function as(actor: Actor) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = actor as never; next(); });
    app.use("/api", issueRoutes(t.db, {} as never, { pluginWorkerManager: t.pluginWorkerManager }), agentRoutes(t.db), issueTreeControlRoutes(t.db));
    app.use(errorHandler);
    return request(app);
  }
  async function comment(body: string, actor: Actor, interrupt = false) {
    const answer = await as(actor).post(`/api/issues/${t.issueId}/comments`).send({ body, ...(interrupt ? { interrupt } : {}) });
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
    return answer.body.id as string;
  }
  /** Another agent's comment that no turn takes in: it is saved behind the run. */
  async function leaves(body: string, actor: Actor) {
    const id = await comment(body, actor);
    await expect.poll(async () => (await waiting()).some(wake => wake.status === "deferred_issue_execution" && queuedCommentIdsFromWakePayload(wake.payload).includes(id)),
      { timeout: 30_000, message: "the comment is saved" }).toBe(true);
    return id;
  }
  const stop = (runId: string) => as(person()).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(answer => answer);
  const setStatus = async (status: "blocked" | "in_progress" | "done" | "cancelled") => {
    await issueService(t.db).update(t.issueId, { status, actorUserId: t.owner } as never);
  };

  /** All that the page says about waiting messages of agents. */
  const notices = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")))
    .orderBy(asc(issueComments.createdAt))).filter(row => /^(No a|A)gent messages waiting/.test(row.presentation?.title ?? ""));
  const said = async () => (await notices()).map(row => ({ title: row.presentation!.title, tone: row.presentation!.tone, body: row.body }));
  const waiting = () => t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
    sql`${agentWakeupRequests.status} in ('queued', 'claimed', 'deferred_issue_execution')`));
  const status = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
  const report = async () => JSON.stringify({ task: await status(), notices: await said(), runs: (await t.runs()).map(run => [run.status, run.errorCode, run.error]),
    turns: (await t.turns()).map(turn => [turn.thread, turn.text]), waits: (await waiting()).map(wake => [wake.requestedByActorType, wake.status, wake.payload?.executionWait]),
    holds: (await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId))).map(hold => [hold.cause, hold.status, hold.outcome]) });
  const says = (expected: unknown[], message: string) => expect.poll(said, { timeout: 75_000, interval: 250, message }).toEqual(expected)
    .catch(async error => { throw new Error(`${error.message}\n${await report()}`); });

  /** Every look that the server takes at the waiting messages, by hand, so that nothing has to be waited for. */
  async function serverLooks() {
    for (let round = 0; round < 3; round++) {
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      for (const wake of await waiting()) await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId, requestId: wake.id });
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId } as never);
      await t.heartbeat.resumeQueuedRuns();
    }
  }
  /** Nothing but the notice came of it: no run, no block, no card. */
  async function nothingElse(runs: number) {
    await serverLooks();
    expect((await t.runs()).length, await report()).toBe(runs);
    expect(await status(), await report()).toBe("in_progress");
    expect(await t.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, t.issueId))).toEqual([]);
  }

  const over = (runId: string) => expect.poll(async () => { const run = (await t.runs()).find(each => each.id === runId)!; return run.finishedAt ? run.status : "at work"; },
    { timeout: 90_000 }).toBe("cancelled");
  const released = () => expect.poll(async () => (await t.db.select({ run: issues.executionRunId }).from(issues).where(eq(issues.id, t.issueId)))[0]!.run, { timeout: 60_000 }).toBeNull();

  async function firstTurn(provider: "codex" | "pi" = "codex") {
    t = await refusingSandboxTask(fixture, { codex: provider === "codex" });
    t.provider.reopenRecordedFolder = true;
    signals = [];
    stopListening = subscribeCompanyLiveEvents(t.companyId, event => {
      if (event.payload.action === "issue.waiting_notice_written" && event.payload.entityId === t.issueId) signals.push(said());
    });
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await startServer();
    await t.answersStop();
  }
  /** The model is in the middle of its second turn, and that turn takes no further message in. */
  async function turnAtWork(provider?: "codex" | "pi") {
    await firstTurn(provider);
    await t.refuseSteer();
    await t.endlessTurns(true);
    await t.say("Check May.");
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(2);
    const run = (await t.runs()).at(-1)!;
    await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, run.id))).map(event => event.type), { timeout: 30_000 }).toContain("turn.started");
    await t.endlessTurns(false);
    return run;
  }
  /** The second run is still getting its computer: no turn of it has begun. `go` lets that go on. */
  async function runStarting() {
    await firstTurn();
    let go!: () => void, asked = false;
    const free = new Promise<void>(resolve => { go = resolve; });
    t.provider.before = async method => { if (/AcquireLease|ResumeLease|RealizeWorkspace|Execute|SyncIn/.test(method)) { asked = true; await free; } };
    await t.say("Check May.");
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(() => asked, { timeout: 60_000 }).toBe(true);
    return { run: (await t.runs()).at(-1)!, go };
  }

  /** The person writes: the waiting message goes along, and the notice says that nothing waits. */
  async function personWrites(notice: string) {
    expect(await t.heard("Only April, please."), await report()).toBe(0);
    await comment("Go on.", person());
    await expect.poll(() => t.heard("Go on."), { timeout: 90_000 }).toBe(1).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
    expect(await t.heard("Only April, please."), await report()).toBe(1);
    expect(await waiting().then(all => all.filter(wake => wake.status === "deferred_issue_execution")), await report()).toEqual([]);
    await says([NOTHING], "nothing waits any more");
    expect((await notices())[0]!.id, "the same notice").toBe(notice);
  }

  boxIt.each([["the run is starting", "before"], ["the run is starting", "after"], ["the turn is at work", "before"]] as const)(
    "is said once when the person stops while %s, and it was written %s the press, also after a restart", async (when, written) => {
      const starting = when === "the run is starting" ? await runStarting() : undefined, run = starting?.run ?? await turnAtWork(), lead = await colleague();
      if (written === "before") await leaves("Only April, please.", lead);
      expect(await said(), "the run may still take it").toEqual([]);
      const pressed = stop(run.id);
      if (written === "after") {
        await expect.poll(async () => { const { resultJson } = (await t.runs()).find(each => each.id === run.id)!; return Boolean(resultJson?.startupCancellation ?? resultJson?.personStop); },
          { timeout: 30_000 }).toBe(true);
        await comment("Only April, please.", lead);
      }
      starting?.go();
      expect((await pressed).status).toBeLessThan(300);
      await over(run.id);
      await says([ONE], "the notice after the Stop");
      const runs = (await t.runs()).length, [notice] = await notices();
      await nothingElse(runs);
      await stopServer();
      await startServer();
      await nothingElse(runs);
      expect(await said(), "once, also after a restart").toEqual([ONE]);
      await personWrites(notice!.id);
      // Before its turn the stopped run changed nothing, so the conversation is the same.
      if (starting) expect(new Set((await t.opens()).map(open => open.thread)).size, "one conversation").toBe(1);
    }, 500_000);

  boxIt("is said by a server that starts after the Stop, with the number of messages, and on through a block, until each is deleted", async () => {
    const run = await turnAtWork(), lead = await colleague(), peer = await colleague("Peer");
    const april = await leaves("Only April, please.", lead), june = await leaves("June can wait.", peer);
    await stopServer();
    expect((await stop(run.id)).status).toBeLessThan(300);
    await over(run.id);
    await released();
    expect(await said(), "no server has looked yet").toEqual([]);
    const runs = (await t.runs()).length;
    await startServer();
    await says([TWO], "the notice after a restart");
    const [notice] = await notices();
    // A block has its own words, and they count only what waits for its end. The same notice says both.
    await setStatus("blocked");
    await serverLooks();
    expect(await said(), await report()).toEqual([NOTHING_BLOCKED]);
    await setStatus("in_progress");
    await serverLooks();
    expect(await said(), await report()).toEqual([TWO]);
    // A check that the task has planned is a turn too, and takes them along.
    await t.db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 3_600_000) }).where(eq(issues.id, t.issueId));
    await serverLooks();
    expect(await said(), await report()).toEqual([NOTHING]);
    await t.db.update(issues).set({ monitorNextCheckAt: null }).where(eq(issues.id, t.issueId));
    await serverLooks();
    expect(await said(), await report()).toEqual([TWO]);
    // The two ways a comment goes: its words are blanked, or it is taken back from the queue. Nobody has to look for the notice to follow.
    await stopServer();
    await issueService(t.db).tombstoneComment(april, { actorType: "agent", agentId: String(lead.agentId) });
    expect(await said(), await report()).toEqual([ONE]);
    const gone = await as(peer).delete(`/api/issues/${t.issueId}/comments/${june}?mode=cancel`);
    expect(gone.status, JSON.stringify(gone.body)).toBe(200);
    expect(await said(), await report()).toEqual([NOTHING]);
    expect((await notices()).map(row => row.id), "one notice all the time").toEqual([notice!.id]);
    await nothingElse(runs);
    // The page is told of each change, once it can read it, and of nothing else: the server has looked many times in between.
    expect(await Promise.all(signals)).toEqual([[TWO], [NOTHING_BLOCKED], [TWO], [NOTHING], [TWO], [ONE], [NOTHING]]);
  }, 500_000);

  boxIt.each(["blanked", "taken back"] as const)("is not said any more when the only message is %s", async way => {
    const run = await turnAtWork(), lead = await colleague(), april = await leaves("Only April, please.", lead);
    expect((await stop(run.id)).status).toBeLessThan(300);
    await over(run.id);
    await says([ONE], "the notice after the Stop");
    await stopServer();
    if (way === "blanked") await issueService(t.db).tombstoneComment(april, { actorType: "agent", agentId: String(lead.agentId) });
    else expect((await as(lead).delete(`/api/issues/${t.issueId}/comments/${april}?mode=cancel`)).status).toBe(200);
    expect(await said(), await report()).toEqual([NOTHING]);
    await nothingElse((await t.runs()).length);
    expect(await said(), await report()).toEqual([NOTHING]);
  }, 500_000);

  // The task's own person had written before the Stop. The queue keeps both in one request, in the person's name.
  boxIt("is said too when it waits in one request with older words of the person who pressed Stop", async () => {
    const run = await runStarting(), lead = await colleague();
    await leaves("Also check June.", person());
    await leaves("Only April, please.", lead);
    const pressed = stop(run.run.id);
    await expect.poll(async () => Boolean((await t.runs()).find(each => each.id === run.run.id)!.resultJson?.startupCancellation), { timeout: 30_000 }).toBe(true);
    run.go();
    expect((await pressed).status).toBeLessThan(300);
    await over(run.run.id);
    await says([ONE], "the notice after the Stop");
    const [notice] = await notices();
    await nothingElse((await t.runs()).length);
    await personWrites(notice!.id);
  }, 500_000);

  // A child task ends while the agent is at work. That report waits in the server's own name, and the queue adds the comment to it.
  boxIt("is said too when it waits in one request with the server's report that a child task is done", async () => {
    const run = await turnAtWork(), lead = await colleague();
    await t.db.transaction(tx => enqueueWake({ tx: tx as never, companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, reason: "issue_children_completed",
      idempotencyKey: `issue_children_completed:${t.issueId}:${randomUUID()}`, payload: { completedChildIssueId: randomUUID(), childIssueIds: [], childIssueSummaries: [] },
      contextSnapshot: { childIssueIds: [], childIssueSummaries: [] } }));
    await expect.poll(async () => (await waiting()).some(wake => wake.status === "deferred_issue_execution"), { timeout: 60_000, message: "the report is saved" }).toBe(true);
    await leaves("Only April, please.", lead);
    expect((await waiting()).filter(wake => wake.status === "deferred_issue_execution").map(wake => wake.requestedByActorType), "one request, in the server's name").toEqual(["system"]);
    expect((await stop(run.id)).status).toBeLessThan(300);
    await over(run.id);
    await says([ONE], "the notice after the Stop");
    const [notice] = await notices();
    await nothingElse((await t.runs()).length);
    await personWrites(notice!.id);
  }, 500_000);

  // The request goes, and nobody has written. A server that looks at saved requests finds nothing to look at any more.
  boxIt.each(["takes the task over", "gives the task to another agent", "pauses the task", "closes the task"] as const)("is not said any more once the person %s", async how => {
    const run = await runStarting(), lead = await colleague(), peer = await colleague("Peer");
    // A pause cancels a request of the other agent alone. One with a person's words in it can be kept.
    if (how !== "pauses the task") await leaves("Also check June.", person());
    await leaves("Only April, please.", lead);
    const pressed = stop(run.run.id);
    await expect.poll(async () => Boolean((await t.runs()).find(each => each.id === run.run.id)!.resultJson?.startupCancellation), { timeout: 30_000 }).toBe(true);
    run.go();
    expect((await pressed).status).toBeLessThan(300);
    await over(run.run.id);
    await says([ONE], "the notice after the Stop");
    await stopServer();
    const change = as({ ...person(), isInstanceAdmin: true });
    const answer = how === "pauses the task" ? await change.post(`/api/issues/${t.issueId}/tree-holds`).send({ mode: "pause" }) : await change.patch(`/api/issues/${t.issueId}`).send(
      how === "takes the task over" ? { assigneeAgentId: null, assigneeUserId: t.owner } : how === "closes the task" ? { status: "done" } : { assigneeAgentId: peer.agentId });
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
    await expect.poll(said, { timeout: 15_000, message: "the notice follows" }).toEqual([NOTHING]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
  }, 500_000);

  // The Stop route reports a stopped child on its parent like this: a comment first, then the task's own row.
  boxIt("lets a comment be deleted while another one is being saved on the task", async () => {
    const run = await turnAtWork(), lead = await colleague(), april = await leaves("Only April, please.", lead);
    expect((await stop(run.id)).status).toBeLessThan(300);
    await over(run.id);
    await says([ONE], "the notice after the Stop");
    await stopServer();
    let deleting!: Promise<unknown>, deleted = false;
    await t.db.transaction(async tx => {
      await insertIssueComment(tx as never, { companyId: t.companyId, issueId: t.issueId, body: "A child was stopped.", authorType: "system" });
      deleting = issueService(t.db).tombstoneComment(april, { actorType: "agent", agentId: String(lead.agentId) }).then(() => { deleted = true; });
      deleting.catch(() => undefined);
      // It is through, or it waits for this comment.
      await expect.poll(async () => deleted || (await t.db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
        where wait_event_type = 'Lock' and datname = current_database()`))[0]!.n > 0, { timeout: 30_000 }).toBe(true);
      await tx.update(issues).set({ updatedAt: new Date() }).where(eq(issues.id, t.issueId));
    });
    await deleting;
    expect(await said(), await report()).toEqual([NOTHING]);
  }, 500_000);

  // Written after the press, while the start is being ended: the comment names that recovery, and goes on waiting when it is over.
  async function writtenIntoTheStop() {
    const { run, go } = await runStarting(), lead = await colleague(), pressed = stop(run.id);
    await expect.poll(async () => Boolean((await t.runs()).find(each => each.id === run.id)!.resultJson?.startupCancellation), { timeout: 30_000 }).toBe(true);
    const april = await leaves("Only April, please.", lead);
    expect((await waiting()).map(wake => (wake.payload?.executionWait as { reason?: string } | undefined)?.reason)).toEqual(["execution_recovery"]);
    await stopServer();
    go();
    expect((await pressed).status).toBeLessThan(300);
    await over(run.id);
    return { lead, april };
  }

  boxIt("counts what waits for the end of a block as before, in the same words", async () => {
    const { lead, april } = await writtenIntoTheStop();
    await setStatus("blocked");
    await serverLooks();
    expect(await said(), await report()).toEqual([{ title: "Agent messages waiting", tone: "warning", body: "1 message from an agent is waiting until this task is unblocked." }]);
    await issueService(t.db).tombstoneComment(april, { actorType: "agent", agentId: String(lead.agentId) });
    await serverLooks();
    expect((await said()).map(notice => notice.body), await report()).toEqual(["No agent messages are waiting for this task to be unblocked."]);
  }, 500_000);

  boxIt("is not begun on a cancelled task", async () => {
    await writtenIntoTheStop();
    await setStatus("cancelled");
    await serverLooks();
    expect(await said(), await report()).toEqual([]);
  }, 500_000);

  boxIt("is one notice from a block to the open task, and none on a closed one", async () => {
    await writtenIntoTheStop();
    await setStatus("done");
    await serverLooks();
    expect(await said(), "nothing new on a closed task").toEqual([]);
    expect(await waiting().then(all => all.length), await report()).toBe(1);
    await setStatus("in_progress");
    await setStatus("blocked");
    await serverLooks();
    const [notice] = await notices();
    expect(notice?.presentation?.title, await report()).toBe("Agent messages waiting");
    await setStatus("in_progress");
    await serverLooks();
    expect(await said(), await report()).toEqual([ONE]);
    await setStatus("done");
    await serverLooks();
    expect(await said(), await report()).toEqual([NOTHING]);
    expect((await notices()).map(row => row.id)).toEqual([notice!.id]);
  }, 500_000);

  // What starts by itself needs no notice. These hold without the notice too.
  boxIt.each(["a wait that names another reason", "a run in line", "a planned run"] as const)("is not said with %s: that takes the comment along", async what => {
    const run = await turnAtWork();
    await leaves("Only April, please.", await colleague());
    await stopServer();
    expect((await stop(run.id)).status).toBeLessThan(300);
    await over(run.id);
    await released();
    if (what === "a wait that names another reason") for (const wake of await waiting())
      await writeDeferredExecutionWait(t.db, { companyId: t.companyId, requestId: wake.id }, { reason: "budget", message: "Waiting for the budget." });
    else await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: what === "a run in line" ? "queued" : "scheduled_retry", invocationSource: "automation",
      ...(what === "a planned run" ? { scheduledRetryAt: new Date(Date.now() + 3_600_000) } : {}), responsibleUserId: t.owner, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
    // Only the notice is written: the other looks would start what is in line.
    await upsertParkedAgentMessageNotice(t.db, { companyId: t.companyId, issueId: t.issueId });
    expect(await said(), await report()).toEqual([]);
  }, 500_000);

  boxIt("is not said for the comment that broke the turn off: that one starts", async () => {
    await turnAtWork();
    await comment("Only April, please.", await colleague(), true);
    const seen: unknown[] = [];
    await expect.poll(async () => { seen.push(...await said()); return [(await t.runs()).at(-1)!.status, await t.heard("Only April, please.")]; },
      { timeout: 200_000, interval: 100 }).toEqual(["succeeded", 1]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await serverLooks();
    expect([...seen, ...await said()], await report()).toEqual([]);
  }, 500_000);

  // Pi ends a stopped turn well, and its run hands the queue on.
  boxIt("is not said when the stopped run ended well: the comment starts by itself", async () => {
    const run = await turnAtWork("pi");
    await leaves("Only April, please.", await colleague());
    expect((await stop(run.id)).status).toBeLessThan(300);
    const seen: unknown[] = [];
    await expect.poll(async () => { seen.push(...await said()); return [(await t.runs()).at(-1)!.status, await t.heard("Only April, please.")]; },
      { timeout: 200_000, interval: 100 }).toEqual(["succeeded", 1]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    expect((await t.runs()).find(each => each.id === run.id)).toMatchObject({ status: "succeeded", resultJson: { personStop: { userId: t.owner } } });
    await serverLooks();
    expect([...seen, ...await said()], await report()).toEqual([]);
  }, 500_000);

  boxIt("is not said while an ordinary turn runs, or after that turn has finished the task", async () => {
    await firstTurn();
    await t.refuseSteer();
    await t.hold("answer");
    await t.say("Check May.");
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(2);
    await leaves("Only April, please.", await colleague());
    await serverLooks();
    expect(await said(), await report()).toEqual([]);
    await t.release("answer");
    await expect.poll(async () => (await waiting()).length, { timeout: 90_000 }).toBe(0).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await serverLooks();
    expect(await said(), await report()).toEqual([]);
  }, 500_000);
});
