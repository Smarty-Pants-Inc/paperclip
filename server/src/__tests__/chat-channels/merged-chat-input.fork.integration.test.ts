import express from "express";
import request from "supertest";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtempSync, writeFileSync } from "node:fs";
import { readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, chatActions, chatDeliveries, chatEndpoints, companies, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { extractWakeCommentIds, heartbeatService } from "../../services/heartbeat.js";
import { settleProviderReturnedStopInput } from "../../services/person-stop-before-turn.js";
import { queuedCommentIdsFromWakePayload as queuedIds } from "../../lib/queued-comment-context.js";
import { requestTaskRetry } from "../../services/task-retry.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createChatChannelHarness } from "./harness.js";
import { type TestDb, describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";

// Two messages in one chat thread, A then B, arrive while the agent's turn holds the task. The channel merges B into A's
// waiting chat receipt (A's receipt lists both) and marks B's own receipt coalesced into it. The chat's own owner admits a
// receipt with its own message only (the stranded sweep after a deferred release, a person's Stop), so B must get its own
// receipt back first. A runs, then B, each on its own receipt, once.
describeEmbeddedPostgres("a chat message merged into an earlier waiting message", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });

  async function mergedBehindRunningTurn(channel: string) {
    const fixture = await h.seedCompany();
    const { companyId, assignedAgentId: agentId } = fixture;
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    const slack = await h.configuredSlackEndpoint(fixture, { linkedBoardUser: true });
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, slack.endpoint.id));
    const { thread } = makeThread({ channelId: channel, id: `slack:${channel}:200.1`, name: "notes" });
    const deliver = (id: string, text: string, mentioned = false, userId = "UBOARD") => h.deliverMessage({
      callbacks: slack.callbacks, endpointId: slack.endpoint.id, thread, trigger: mentioned ? "mention" : "subscribed_message",
      message: makeMessage({ id, text, userId, mentioned }) });
    await deliver("200.1", "@maya draft the notes", true);
    const [conversation] = await h.readChatConversationsByEndpointId(slack.endpoint.id);
    const issueId = conversation!.issueId!;
    await db.update(agents).set({ adapterType: "paperclip_runner", status: "running",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    // The agent's turn on the opening message, running on Pi, holds the task.
    const [opening] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const startedAt = new Date(Date.now() - 60_000);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
      startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt, invocationSource: "assignment", responsibleUserId: "owner-user",
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId, taskId: issueId, chatConversationId: conversation!.id, wakeCommentIds: [opening!.payload?.wakeCommentId] } })
      .returning();
    await db.update(agentWakeupRequests).set({ status: "completed", runId: run!.id, finishedAt: new Date() }).where(eq(agentWakeupRequests.id, opening!.id));
    await db.update(issues).set({ status: "in_progress", executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db);
    slack.wakeup.mockImplementation(heartbeat.wakeup);

    await deliver("200.2", "Use the March figures.");
    await deliver("200.3", "And add a summary line.");
    const comments = await h.readIssueCommentsByIssueId(issueId);
    const a = comments.find(row => row.body.includes("March figures"))!;
    const b = comments.find(row => row.body.includes("summary line"))!;
    const [host, ownB] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`, sql`${agentWakeupRequests.id} <> ${opening!.id}::uuid`))
      .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
    // The channel merged them: A's receipt holds both, and B's own receipt is coalesced into it.
    expect(queuedIds(host!.payload)).toEqual([a.id, b.id]);
    expect(ownB).toMatchObject({ status: "coalesced", runId: null, payload: { coalescedIntoWakeupRequestId: host!.id } });

    const later = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.id} <> ${run!.id}::uuid`))
      .orderBy(asc(heartbeatRuns.createdAt));
    // The run's release committed but its queue drain was deferred (it failed after the result commit), so the stranded
    // sweep hands the saved chat receipt to the chat's own owner.
    const sweep = async () => {
      for (let pass = 0; pass < 2; pass += 1) {
        await heartbeat.reconcileStrandedAssignedIssues({ companyId });
        await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '2 minutes'` }).where(eq(agentWakeupRequests.companyId, companyId));
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      }
    };
    // The agent's one run slot is busy elsewhere, so a new turn stays queued and the test alone ends it.
    const [elsewhere] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    const release = async (status: "succeeded" | "cancelled") => {
      await db.update(heartbeatRuns).set({ status, finishedAt: new Date(), ...(status === "cancelled" ? { errorCode: "cancelled" } : {}) })
        .where(eq(heartbeatRuns.id, run!.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
    };
    // The task's current turn ends, and the sweep looks again; repeated for as many turns as are asked for.
    const finish = async (runId: string, status = "succeeded") => {
      await db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
    };
    const takeTurns = async (turns: number) => {
      for (let turn = 0; turn < turns; turn += 1) {
        await sweep();
        const latest = (await later()).at(-1);
        if (latest) await finish(latest.id);
      }
      await sweep();
    };
    // The linked person edits the saved queue through the board's own queue routes.
    const board = express();
    board.use(express.json());
    board.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", source: "session", userId: "owner-user", companyIds: [companyId],
        memberships: [{ companyId, status: "active", membershipRole: "operator" }], isInstanceAdmin: false };
      next();
    });
    board.use("/api", issueRoutes(db, {} as never, {}));
    board.use(errorHandler);
    const queue = async () => {
      const read = await request(board).get(`/api/issues/${issueId}/queued-comments`);
      expect(read.status, JSON.stringify(read.body)).toBe(200);
      return read.body as { queueId: string; revision: string; entries: Array<{ comment: { id: string } }> };
    };
    // One more message in the same thread; it merges into A's receipt too.
    const another = async (id: string, text: string, userId?: string) => {
      await deliver(id, text, false, userId);
      return (await h.readIssueCommentsByIssueId(issueId)).find(row => row.body.includes(text))!;
    };
    const receiptOf = async (commentId: string) => {
      const [row] = await db.select({ receipt: agentWakeupRequests, action: chatActions }).from(agentWakeupRequests)
        .innerJoin(chatActions, eq(chatActions.id, agentWakeupRequests.id)).where(and(eq(agentWakeupRequests.companyId, companyId),
          eq(chatActions.kind, "inbound_wakeup"), sql`${chatActions.payload}->>'commentId' = ${commentId}`));
      return row!;
    };
    // The worker's own look at one receipt, as its queue hint asks for.
    const look = (requestId: string) => heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId });
    const discard = async (commentId: string) => {
      const saved = await queue();
      const answer = await request(board).delete(`/api/issues/${issueId}/queued-comments/${commentId}`)
        .send({ queueId: saved.queueId, revision: saved.revision });
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    };
    const inputs = async () => (await later()).map(row => extractWakeCommentIds(row.contextSnapshot));
    return { agentId, slack, another, receiptOf, look, discard, inputs, companyId, issueId, conversation: conversation!, run: run!, heartbeat, a, b, host: host!, ownB: ownB!, later, sweep, release,
      finish, takeTurns, elsewhere: elsewhere! };
  }

  it("runs the earlier message, then the merged one, when the turn ends", async () => {
    const f = await mergedBehindRunningTurn("CMERGEEND");
    await f.release("succeeded");
    await f.takeTurns(3);
    const runs = await f.later();
    expect(await f.inputs(), "A, then B, once each").toEqual([[f.a.id], [f.b.id]]);
    for (const [index, id] of [f.a.id, f.b.id].entries()) {
      expect(runs[index]!.contextSnapshot).toMatchObject({ chatConversationId: f.conversation.id });
      expect(runs[index]!.responsibleUserId).toBe("owner-user");
      const { receipt } = await f.receiptOf(id);
      expect(receipt, "each on its own receipt").toMatchObject({ runId: runs[index]!.id, payload: { wakeCommentId: id } });
      expect(receipt.status).not.toBe("coalesced");
    }
  }, 120_000);

  it("runs both after a person's Stop with nothing steered", async () => {
    const f = await mergedBehindRunningTurn("CMERGESTOP");
    // The linked person presses Stop with neither message steered; Pi hands nothing back.
    await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date().toISOString(), userId: "owner-user" } } })
      .where(eq(heartbeatRuns.id, f.run.id));
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    await settleProviderReturnedStopInput(db, stopped!, []);
    await f.release("cancelled");
    await f.takeTurns(3);
    expect(await f.inputs()).toEqual([[f.a.id], [f.b.id]]);
    const [settled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    expect((settled!.resultJson as { personStop?: { returned?: string[] } }).personStop?.returned ?? [],
      "nothing goes to the input box").toEqual([]);
  }, 120_000);

  it("runs three merged messages one by one, and a Retry replays only the failed run's own message", async () => {
    const f = await mergedBehindRunningTurn("CMERGERETRY");
    const c = await f.another("200.4", "Then send it to finance.");
    await f.release("succeeded");
    await f.takeTurns(2);
    expect(await f.inputs()).toEqual([[f.a.id], [f.b.id], [c.id]]);
    // The last run failed before it did anything. The person presses Retry.
    const failed = (await f.later()).at(-1)!;
    await f.finish(failed.id, "failed");
    await db.update(heartbeatRuns).set({ errorCode: "setup_failed", error: "setup_failed", startedAt: null,
      runtimeMode: "legacy", resultJson: null, runnerProfileJson: {} }).where(eq(heartbeatRuns.id, failed.id));
    const retry = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: "owner-user", actorSource: "cloud_tenant",
      observedRunId: failed.id, idempotencyKey: randomUUID(), prepareChatRetry: f.slack.service.prepareFailedChatRunRetry });
    expect(retry.chatActionId, "the exact chat replay was accepted").toBeTruthy();
    const [action] = await h.readChatActionsById(retry.chatActionId!);
    expect((action!.payload as { commentIds?: string[] }).commentIds).toEqual([c.id]);
  }, 120_000);

  it("runs the merged message when the person discards the earlier one", async () => {
    const f = await mergedBehindRunningTurn("CMERGEDROPA");
    await f.discard(f.a.id);
    await f.release("succeeded");
    await f.takeTurns(2);
    expect(await f.inputs()).toEqual([[f.b.id]]);
  }, 120_000);

  it("does not run a merged message that the person discards", async () => {
    const f = await mergedBehindRunningTurn("CMERGEDROPB");
    await f.discard(f.b.id);
    await f.release("succeeded");
    await f.takeTurns(2);
    expect(await f.inputs()).toEqual([[f.a.id]]);
  }, 120_000);

  it("runs a merged message that is still settling once it has settled", async () => {
    const f = await mergedBehindRunningTurn("CMERGEPENDING");
    const own = await f.receiptOf(f.b.id);
    await db.update(chatActions).set({ status: "issued" }).where(eq(chatActions.id, own.action.id));
    await f.release("succeeded");
    await f.takeTurns(2);
    expect(await f.inputs(), "B is not settled yet").toEqual([[f.a.id]]);
    await db.update(chatActions).set({ status: "processed" }).where(eq(chatActions.id, own.action.id));
    await f.look(own.receipt.id);
    expect(await f.inputs()).toEqual([[f.a.id], [f.b.id]]);
  }, 120_000);

  it("runs the merged message when the earlier one is refused for good", async () => {
    const f = await mergedBehindRunningTurn("CMERGEREFUSED");
    // A's source is gone, but the queue still lists A.
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, f.a.id));
    await f.release("succeeded");
    await f.takeTurns(2);
    expect(await f.inputs()).toEqual([[f.b.id]]);
    expect((await f.receiptOf(f.a.id)).receipt).toMatchObject({ status: "skipped", runId: null });
  }, 120_000);

  it("does not hold the merged message behind the earlier one's retries", async () => {
    const f = await mergedBehindRunningTurn("CMERGEBACKOFF");
    // A's delivery is not accepted now. The owner tries A again later, for up to a day.
    const own = await f.receiptOf(f.a.id);
    await db.update(chatDeliveries).set({ state: "failed" }).where(eq(chatDeliveries.id, own.action.deliveryId!));
    await f.release("succeeded");
    await f.takeTurns(2);
    expect(await f.inputs()).toEqual([[f.b.id]]);
    const waiting = (await f.receiptOf(f.a.id)).receipt;
    expect(waiting, "A still waits for its next try").toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(waiting.payload).toHaveProperty("chatResume");
    // Accepted after all, A runs too.
    await db.update(chatDeliveries).set({ state: "processed" }).where(eq(chatDeliveries.id, own.action.deliveryId!));
    await f.look(waiting.id);
    expect(await f.inputs()).toEqual([[f.b.id], [f.a.id]]);
  }, 120_000);

  for (const first of ["A", "C"] as const) {
    it(`runs only the recent one of three merged messages on a closed task (the sweep takes ${first} first)`, async () => {
      const f = await mergedBehindRunningTurn(`CMERGEOLD${first}`);
      const c = await f.another("200.4", "Then send it to finance.");
      await f.release("succeeded");
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.issueId));
      // A and B are older than the reopen window of a closed task; C is recent.
      await db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - 2 * 60 * 60_000) })
        .where(sql`${agentWakeupRequests.id} in (${f.host.id}, ${f.ownB.id})`);
      const ids = await Promise.all([f.a.id, f.b.id, c.id].map(async id => (await f.receiptOf(id)).receipt.id));
      for (const id of first === "A" ? ids : [...ids].reverse()) await f.look(id);
      await f.takeTurns(3);
      expect(await f.inputs()).toEqual([[c.id]]);
      for (const id of [f.a.id, f.b.id]) expect((await f.receiptOf(id)).receipt).toMatchObject({ status: "skipped", error: "task_closed", runId: null });
    }, 120_000);
  }

  it("runs the merged message when the earlier one's run closes the task", async () => {
    const f = await mergedBehindRunningTurn("CMERGECLOSES");
    await f.release("succeeded");
    // Real turns from here: a process holds the turn until the test opens the pipe, and its own end releases the task.
    const dir = mkdtempSync(path.join(tmpdir(), "merged-chat-")), pipe = path.join(dir, "end"), started = path.join(dir, "started"), gate = path.join(dir, "gate");
    execFileSync("mkfifo", [pipe, started]);
    writeFileSync(gate, "hold");
    const script = `const fs=require("fs");if(fs.existsSync(${JSON.stringify(gate)})){fs.unlinkSync(${JSON.stringify(gate)});fs.writeFileSync(${JSON.stringify(started)},"1");fs.readFileSync(${JSON.stringify(pipe)});}`;
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.elsewhere.id));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", script] } }).where(eq(agents.id, f.agentId));
    await f.look(f.host.id);
    expect(await f.inputs()).toEqual([[f.a.id]]);
    // The agent closes the task in A's turn, then the turn ends.
    await readFile(started);
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.issueId));
    await writeFile(pipe, "end");
    await f.heartbeat.drainActiveRunExecutions();
    expect(await f.inputs(), "the turn's own end starts B, without a sweep").toEqual([[f.a.id], [f.b.id]]);
    await f.sweep();
    expect(await f.inputs(), "once").toHaveLength(2);
    expect((await f.later())[1]!.contextSnapshot, "still in its own conversation").toMatchObject({ chatConversationId: f.conversation.id });
  }, 120_000);

  it("keeps a message that arrives after the split, in its turn", async () => {
    const f = await mergedBehindRunningTurn("CMERGELATER");
    await f.release("succeeded");
    await f.sweep();
    expect(await f.inputs()).toEqual([[f.a.id]]);
    // A's turn is running, and B waits on its own receipt behind it. Two more messages arrive.
    const turn = (await f.later()).at(-1)!;
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, turn.id));
    await db.update(issues).set({ executionRunId: turn.id, executionLockedAt: new Date() }).where(eq(issues.id, f.issueId));
    const c = await f.another("200.5", "Then send it to finance.");
    const d = await f.another("200.6", "Copy me too.");
    await f.finish(turn.id);
    await f.takeTurns(4);
    expect(await f.inputs()).toEqual([[f.a.id], [f.b.id], [c.id], [d.id]]);
  }, 120_000);

  it("runs every message of two senders' receipts on a closed task", async () => {
    const f = await mergedBehindRunningTurn("CMERGEPEERS");
    const x = await f.another("200.5", "Please add a chart.", "UGUEST");
    const y = await f.another("200.6", "A bar chart is fine.", "UGUEST");
    expect(queuedIds((await f.receiptOf(x.id)).receipt.payload)).toEqual([x.id, y.id]);
    await f.release("succeeded");
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.issueId));
    await f.takeTurns(5);
    const ran = (await f.inputs()).flat();
    expect([...ran].sort(), "all four, once each").toEqual([f.a.id, f.b.id, x.id, y.id].sort());
    expect(ran.indexOf(f.a.id)).toBeLessThan(ran.indexOf(f.b.id));
    expect(ran.indexOf(x.id)).toBeLessThan(ran.indexOf(y.id));
  }, 120_000);
});
