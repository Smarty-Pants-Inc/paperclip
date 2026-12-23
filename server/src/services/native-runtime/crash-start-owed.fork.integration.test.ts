import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { agentRoutes } from "../../routes/agents.js";
import { createAgentLifecycle } from "../agent-lifecycle.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { returnedMessageMayStart } from "./crash-start-returned.fork.js";
import { withCrashStartWait } from "./crash-start-waiting.fork.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { requestTaskRetry } from "../task-retry.js";

// The provider crashed while it opened a saved conversation. The server goes on in it by itself, but only when the files of the fallen
// run are saved. A person who wrote before that lost the conversation, and a Retry fell. Both wait for that start now, and go with it.
// The server tries once. When that start falls too, takes longer than twenty minutes or the conversation is gone, the message is
// answered by itself in a new conversation; nobody has to write again.
const VIOLET = "Check the violet ledger", ORANGE = "Check the orange ledger";
describeEmbeddedPostgres("a person comes before the server's own start after a crash", () => {
  const crash = piCrashFixture();
  async function task(fault: "exit" | "timeout" = "exit", during: "workspace" | "opening" | undefined = "workspace") {
    const t = await crash(fault, during);
    // The plays share one database: a task that an earlier play left waiting would be served in this one.
    await t.db.update(issues).set({ status: "cancelled" }).where(ne(issues.id, t.issueId));
    await t.db.update(agentWakeupRequests).set({ status: "cancelled" }).where(and(ne(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await t.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "cancelled" }).where(and(ne(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.status, "active")));
    const before = (await t.opens()).filter(open => open.startsWith("thread/start")).length;
    const lines = async (file: string) => (await readFile(join(t.root, file), "utf8")).trim().split("\n");
    const wakes = () => t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)).orderBy(asc(agentWakeupRequests.requestedAt));
    const waiting = async () => (await wakes()).filter(wake => wake.status === "deferred_issue_execution");
    const heard = async () => ({ violet: (await lines("deliveries")).map(Number), orange: (await lines("edited")).map(Number) });
    /** Which run took which message in, by the numbers they were written in. */
    const took = async () => {
      const written = (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "user")))
        .orderBy(asc(issueComments.createdAt))).map(comment => comment.id);
      return (await t.runs()).map(run => {
        const context = (run.contextSnapshot ?? {}) as Record<string, any>;
        const ids = [...new Set([...(context.wakeCommentIds ?? []), context.wakeCommentId, ...(context.firstTurnQueuedInput?.commentIds ?? [])])];
        return ids.filter(id => written.includes(id)).map(id => written.indexOf(id) + 1);
      });
    };
    return { ...t, before, wakes, waiting, heard, took,
      async write(body: string, person = t.owner, context: Record<string, unknown> = {}) {
        const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
          requestedByActorId: person, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented", ...context } });
        return comment!.id;
      },
      async retry() {
        const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
          observedRunId: t.crashed.id, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
      },
      async person() {
        const id = randomUUID();
        await t.db.insert(authUsers).values({ id, name: "Second", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "admin" });
        return id;
      },
      /** The fall lies this many minutes back. */
      async age(minutes: number) {
        const at = new Date(Date.now() - minutes * 60_000);
        await t.db.update(heartbeatRuns).set({ finishedAt: at }).where(eq(heartbeatRuns.id, t.crashed.id));
        await t.db.update(issueRecoveryActions).set({ createdAt: at }).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
      },
      /** What the server does by itself, `own` = also its own start after the crash. Nobody writes or presses. */
      async passes(own = true, times = 3) {
        for (let pass = 0; pass < times; pass++) {
          if (own) { await settleUnrecoverableExecutions(t.db, new Date()); await deliverReconciledExecutions(t.db, t.heartbeat.wakeup); }
          // A pass leaves a message alone that it saw within the last half minute.
          await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 60_000) }).where(and(eq(agentWakeupRequests.agentId, t.agentId),
            eq(agentWakeupRequests.status, "deferred_issue_execution")));
          await t.heartbeat.resumeDeferredExecutionReceipts({});
          await t.drain();
        }
        return t.runs();
      } };
  }
  const sum = (times: number[]) => times.reduce((all, one) => all + one, 0);
  type Task = Awaited<ReturnType<typeof task>>;
  async function answeredAnew(t: Task) {
    expect((await t.runs()).length).toBeLessThanOrEqual(4);
    expect(sum((await t.heard()).violet)).toBe(1);
    expect(await t.waiting()).toEqual([]);
    const last = (await t.runs()).at(-1)!;
    expect(last.status).toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(t.first.nativeSessionId);
    expect((await t.opens()).filter(open => open.startsWith("thread/start"))).toHaveLength(t.before + 1);
  }

  realProcessIt.each([["exit", true], ["exit", false], ["timeout", true]] as const)("the server's start falls too (%s, saved files: %s): the waiting message is answered in a new conversation", async (fault, files) => {
    const t = await task(fault);
    if (!files) await t.db.delete(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.cause, "native_continuation_requires_reconciliation")));
    await t.write(VIOLET);
    await t.recover(fault);
    await writeFile(t.mode, "ok");
    await t.passes();
    expect((await t.opens()).filter(open => open === t.resume), "one start of the server's own").toHaveLength(2);
    await answeredAnew(t);
  }, 300_000);

  realProcessIt("the message whose own run crashed first is answered in a new conversation when the server's start falls too", async () => {
    const t = await task("exit", "opening");
    await t.recover("exit");
    await writeFile(t.mode, "ok");
    await t.passes();
    await answeredAnew(t);
    const notices = await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")));
    expect(JSON.stringify(notices), "nobody asked for a new one").toContain("the saved conversation could not be continued");
    // Nothing is left for a person to decide.
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 180_000);

  realProcessIt("nothing comes back once the first turn was committed to go to the model, also when no event of it was written", async () => {
    const t = await task("exit", "opening");
    t.edits.beforeResume = async execution => {
      await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"firstTurnDispatchCommitted":true}'::jsonb` })
        .where(eq(heartbeatRuns.id, execution.binding.runId));
    };
    await t.recover("exit");
    t.edits.beforeResume = undefined;
    await writeFile(t.mode, "ok");
    await t.passes();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "failed"]);
    expect(await t.waiting()).toEqual([]);
    // It is not silent: the task stands at the board.
    expect((await t.holds()).filter(hold => hold.status === "active").map(hold => hold.ownerType)).toEqual(["board"]);
  }, 180_000);

  realProcessIt("a message that came back stays after a person's \"blocked\", a Stop, the end of the task and for another agent", async () => {
    const t = await task("exit", "opening");
    await t.recover("exit");
    const start = (await t.runs())[2]!, action = eq(issueRecoveryActions.sourceIssueId, t.issueId);
    const may = () => returnedMessageMayStart(t.db, start, t.issueId, { crashStartReturned: start.id });
    const put = (values: Partial<typeof issues.$inferInsert>) => t.db.update(issues).set({ status: "in_progress", assigneeAgentId: t.agentId, ...values }).where(eq(issues.id, t.issueId));
    await put({});
    expect(await may()).toBe(true);
    expect(await returnedMessageMayStart(t.db, start, t.issueId, { crashStartReturned: t.crashed.id }), "of another run").toBe(false);
    for (const values of [{ status: "done" }, { status: "cancelled" }, { assigneeAgentId: null }] as const) { await put(values); expect(await may()).toBe(false); }
    await put({});
    // The server could not save the files of a run: that is no person's decision.
    const [hold] = await t.db.select().from(issueRecoveryActions).where(and(action, sql`${issueRecoveryActions.evidence}->>'runId' = ${start.id}`));
    const settle = (evidence: Record<string, unknown>) => t.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked", resolvedAt: new Date(), evidence }).where(eq(issueRecoveryActions.id, hold!.id));
    await settle({ ...hold!.evidence, automaticRecovery: { replay: "blocked" } });
    expect(await may()).toBe(true);
    await settle(hold!.evidence);
    expect(await may()).toBe(false);
    await settle({ ...hold!.evidence, automaticRecovery: { replay: "blocked" } });
    await t.db.update(heartbeatRuns).set({ resultJson: { ...start.resultJson, personStop: { requestedAt: new Date().toISOString(), userId: t.owner } } }).where(eq(heartbeatRuns.id, start.id));
    expect(await may()).toBe(false);
  }, 180_000);

  realProcessIt("the server's start falls too: a Retry that waited goes on in a new conversation", async () => {
    const t = await task();
    await t.retry();
    await t.recover("exit");
    await writeFile(t.mode, "ok");
    await t.passes();
    const last = (await t.runs()).at(-1)!;
    expect(last.status).toBe("succeeded");
    expect(last.nativeSessionId).not.toBe(t.first.nativeSessionId);
  }, 180_000);

  realProcessIt("the saved conversation is gone: the waiting message is answered in a new one", async () => {
    const t = await task();
    await t.write(VIOLET);
    await t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
    await writeFile(t.mode, "ok");
    await t.passes();
    await answeredAnew(t);
  }, 180_000);

  realProcessIt("waits twenty minutes from the fall, not longer", async () => {
    const t = await task();
    await writeFile(t.mode, "ok");
    await t.write(VIOLET);
    await t.age(19);
    await t.passes(false);
    expect(await t.heard()).toMatchObject({ violet: [0] });
    await t.age(21);
    await t.passes(false);
    await answeredAnew(t);
  }, 180_000);

  async function agentWrites(t: Task) {
    const [writer] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Writer", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: writer!.id, body: ORANGE }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: writer!.id,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }
  realProcessIt("another agent's message goes with the server's start, and waits again when that start falls", async () => {
    const t = await task();
    await agentWrites(t);
    await t.recover("ok");
    await t.passes();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect(sum((await t.heard()).orange)).toBe(1);
    expect(await t.waiting()).toEqual([]);

    const fallen = await task();
    await agentWrites(fallen);
    await fallen.recover("exit");
    await writeFile(fallen.mode, "ok");
    await fallen.passes();
    // The task stands at the board now: an agent's message does not answer for a person.
    expect((await fallen.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "failed"]);
    expect((await fallen.waiting()).map(wake => wake.requestedByActorType)).toEqual(["agent"]);
  }, 180_000);

  const page = async (t: Task) => taskInterruptionPresentation(t.db, (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!);
  realProcessIt.each(["message", "Retry"])("the page says that it goes on by itself, without Retry, while a %s waits", async who => {
    const t = await task();
    await (who === "Retry" ? t.retry() : t.write(VIOLET));
    await t.drain();
    expect((await t.waiting())[0]!.payload).toMatchObject({ executionWait: {
      message: "Your message waits: the files of the last turn are being saved. It goes on in the same conversation. It can take up to 20 minutes." } });
    for (const minutes of [0, 3, 19]) {
      await t.age(minutes);
      expect(await page(t), `${minutes} minutes after the fall`).toMatchObject({ state: "working", canRetry: false });
      // The words over the task say the same as beside the message, and don't send anybody to Retry.
      const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      const over = await withCrashStartWait(t.db, issue!, await page(t), await getExecutionBlocker(t.db, t.companyId, t.issueId));
      expect(over?.nextAction).toBe(`Your ${who} waits: the files of the last turn are being saved. It goes on in the same conversation. It can take up to 20 minutes.`);
    }
  }, 180_000);

  /** Every message once among the runs that answered, and nothing left. */
  async function eachOnce(t: Task, messages: number) {
    const runs = await t.runs(), took = await t.took();
    expect(took.filter((_, run) => runs[run]!.status === "succeeded").flat()).toEqual(Array.from({ length: messages }, (_, index) => index + 1));
    expect(await t.waiting()).toEqual([]);
    expect(runs.at(-1)!.status).toBe("succeeded");
    expect((await t.opens()).filter(open => open.startsWith("thread/start"))).toHaveLength(t.before);
  }

  realProcessIt.each([true, false])("a message is answered once in the saved conversation (saved files: %s)", async files => {
    const t = await task("exit", files ? "workspace" : undefined);
    await t.write(VIOLET);
    expect(await t.drain(), "it waits for the server's own start").toHaveLength(2);
    await t.recover("ok");
    await t.heartbeat.resumeDeferredExecutionReceipts({});
    await t.passes();
    await eachOnce(t, 1);
    expect(await t.runs()).toHaveLength(3);
    expect(sum((await t.heard()).violet), "the words stand in the prompt once").toBe(1);
  }, 180_000);

  realProcessIt.each([true, false])("a Retry goes with the server's start (saved files: %s)", async files => {
    const t = await task("exit", files ? "workspace" : undefined);
    await t.retry();
    expect(await t.drain()).toHaveLength(2);
    await t.recover("ok");
    await t.passes();
    await eachOnce(t, 0);
    expect(await t.runs()).toHaveLength(3);
  }, 180_000);

  realProcessIt("a person who asks for a new conversation gets it at once", async () => {
    const t = await task();
    await t.write("/new", t.owner, { forceFreshSession: true });
    const runs = await t.drain();
    expect(runs).toHaveLength(3);
    expect(runs[2]!.nativeSessionId).not.toBe(t.first.nativeSessionId);
  }, 180_000);

  /** A person's Stop, as the page sends it. */
  async function pressStop(t: Task, runId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "board", userId: t.owner, companyIds: [t.companyId], source: "local_implicit" }; next(); });
    app.use("/api", agentRoutes(t.db as never, {} as never));
    await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
  }
  realProcessIt.each([["during the wait", "message"], ["during the wait", "Retry"], ["while the server's own start opens the conversation", "message"]])("a person's Stop %s wins (%s)", async (when, who) => {
    const t = await task();
    await (who === "Retry" ? t.retry() : t.write(VIOLET));
    if (when === "during the wait") {
      await pressStop(t, t.crashed.id);
      await writeFile(t.mode, "ok");
      await t.passes();
    } else {
      let pressed: Promise<void> | undefined;
      t.edits.beforeResume = async execution => {
        pressed ??= pressStop(t, execution.binding.runId);
        await expect.poll(async () => (await t.runs()).find(run => run.id === execution.binding.runId)!.resultJson, { timeout: 20_000 })
          .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
      };
      await t.recover("ok");
      await pressed;
      t.edits.beforeResume = undefined;
      await t.passes();
    }
    expect(sum((await t.heard()).violet)).toBe(0);
    expect((await t.runs()).slice(2).filter(run => run.status === "succeeded")).toEqual([]);
    expect(await t.waiting()).toEqual([]);
    // Their message is not gone: it is theirs again, in the input box.
    const stopped = (await t.runs()).findLast(run => (run.resultJson as any)?.personStop)!.resultJson as any;
    if (who === "message") expect(stopped.personStop.returned).toHaveLength(1);
  }, 180_000);

  // Stop reached the run while it was falling, so it ended as failed and not as stopped.
  realProcessIt.each(["the first run", "the first run, pressed before and after the message", "the server's own start"])("a person's Stop while %s falls: no older message starts by itself", async which => {
    const t = await task();
    await t.write(VIOLET);
    const stop = async (runId: string, again = false) => {
      const now = new Date().toISOString(), first = again ? new Date(Date.now() - 60_000).toISOString() : now;
      // The mark keeps the first press; every press is recorded beside it.
      const press = (pressedAt: string) => ({ pressId: randomUUID(), requestId: null, userId: t.owner, pressedAt, target: "finalization", attemptId: null });
      await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
        personStop: { requestedAt: first, userId: t.owner }, ...(again ? { personStopPresses: [press(first), press(now)] } : {}) })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    };
    if (which !== "the server's own start") await stop(t.crashed.id, which !== "the first run");
    else {
      t.edits.beforeResume = async execution => { await stop(execution.binding.runId); };
      await t.recover("exit");
      t.edits.beforeResume = undefined;
    }
    const before = (await t.runs()).length;
    await writeFile(t.mode, "ok");
    await t.passes();
    expect(sum((await t.heard()).violet)).toBe(0);
    expect((await t.runs()).slice(before).filter(run => run.startedAt)).toEqual([]);
    // It is not lost: it stays with the task, and says why.
    expect((await t.waiting()).map(wake => (wake.payload as any).executionWait.reason)).toEqual(["message_predates_stop"]);
    if (which !== "the server's own start") expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 180_000);

  realProcessIt("a press of Stop that missed ends nothing, and one that is still undecided ends nothing for good", async () => {
    const t = await task();
    await t.write(VIOLET);
    await writeFile(t.mode, "ok");
    const requestedAt = new Date().toISOString(), attemptId = randomUUID();
    const put = (state: "pending" | "no_turn") => t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      personStop: { requestedAt, userId: t.owner, interrupt: { attemptId, turnId: "turn", state } },
      personStopPresses: [{ pressId: randomUUID(), requestId: null, userId: t.owner, pressedAt: requestedAt, target: "turn", attemptId }],
      personStopAttempts: [{ attemptId, turnId: "turn", state }] })}::jsonb` }).where(eq(heartbeatRuns.id, t.crashed.id));
    await put("pending");
    await t.passes();
    expect(await t.runs()).toHaveLength(2);
    expect((await t.holds()).filter(hold => hold.status === "active").map(hold => hold.cause)).toEqual(["native_provider_process_crashed"]);
    await put("no_turn");
    // The next look, which would come by its own time.
    await t.db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} - 'freshContinuationCheck'` }).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    await t.passes();
    await eachOnce(t, 1);
    expect(await t.runs()).toHaveLength(3);
  }, 180_000);

  realProcessIt("a person who blocks the task ends the wait: no start of the server's own, and their message is answered as at any blocked task", async () => {
    const t = await task();
    await t.write(VIOLET);
    await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "blocked",
      unblockDescriptor: { owner: { userId: t.owner }, action: "Wait for the April report." } });
    await writeFile(t.mode, "ok");
    await t.passes();
    expect((await t.opens()).filter(open => open === t.resume)).toHaveLength(1);
    await answeredAnew(t);
  }, 180_000);

  // The hold has just been settled and the start is recorded, but nobody has written it yet. The pass over waiting messages comes first.
  const waits = { named: undefined, nameless: { reason: "execution_recovery", message: "Waiting for execution recovery. Your message is saved." }, none: null } as const;
  realProcessIt.each(["named", "nameless", "none"] as const)("a pass between the recorded start and its run starts one run, in the saved conversation (wait: %s)", async wait => {
    const t = await task();
    await t.write(VIOLET);
    // A message that was saved while the fallen run still worked has no wait, or one that names nothing.
    if (wait !== "named") for (const wake of await t.waiting()) {
      const { executionWait: _wait, ...payload } = wake.payload as Record<string, unknown>;
      await t.db.update(agentWakeupRequests).set({ payload: { ...payload, ...(waits[wait] ? { executionWait: waits[wait] } : {}) } }).where(eq(agentWakeupRequests.id, wake.id));
    }
    await writeFile(t.mode, "ok");
    await settleUnrecoverableExecutions(t.db, new Date());
    expect((await t.holds()).find(hold => hold.cause === "native_provider_process_crashed")).toMatchObject({ status: "resolved", outcome: "restored", evidence: { continuationDelivery: "pending" } });
    await t.passes(false, 1);
    await t.passes();
    await eachOnce(t, 1);
    expect(await t.runs()).toHaveLength(3);
  }, 180_000);

  realProcessIt("a pass between the recorded start and its run: a Retry that waits goes with that run", async () => {
    const t = await task();
    await t.retry();
    await writeFile(t.mode, "ok");
    await settleUnrecoverableExecutions(t.db, new Date());
    await t.passes(false, 1);
    await t.passes();
    await eachOnce(t, 0);
    expect(await t.runs()).toHaveLength(3);
  }, 180_000);

  realProcessIt("a pass between the recorded start and its run: when that run falls, the message is answered in a new conversation", async () => {
    const t = await task();
    await t.write(VIOLET);
    await settleUnrecoverableExecutions(t.db, new Date());
    await t.passes(false, 1);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.drain();
    await writeFile(t.mode, "ok");
    await t.passes();
    expect((await t.opens()).filter(open => open === t.resume), "one start of the server's own").toHaveLength(2);
    await answeredAnew(t);
  }, 180_000);

  realProcessIt("several messages of one person come once, in their order", async () => {
    const t = await task();
    for (const body of [VIOLET, ORANGE, "Then write the summary."]) await t.write(body);
    await t.recover("ok");
    await t.passes();
    await eachOnce(t, 3);
  }, 180_000);

  realProcessIt("two persons get a run each", async () => {
    const t = await task();
    const second = await t.person();
    await t.write(VIOLET);
    await t.write(ORANGE, second);
    await t.write("Then write the summary.");
    await t.recover("ok");
    await t.passes();
    for (const run of await t.took()) expect(run.includes(2) && run.length > 1, "one person per run").toBe(false);
    const { violet, orange } = await t.heard();
    expect(violet.filter((times, turn) => times > 0 && orange[turn]! > 0 && turn === violet.findIndex(Boolean)), "nobody else's words in the first person's run").toEqual([]);
    const runs = await t.runs(), took = await t.took();
    expect(took.filter((_, run) => runs[run]!.status === "succeeded").flat().sort()).toEqual([1, 2, 3]);
    expect(await t.waiting()).toEqual([]);
  }, 180_000);

  realProcessIt("what still waits is not in the history of the server's own start, nor its objective", async () => {
    const t = await task();
    await t.write(ORANGE, await t.person());
    await t.recover("ok");
    const start = (await t.runs())[2]!.contextSnapshot as { executionContinuation: { objective: string; messages: { body: string }[] } };
    expect(start.executionContinuation.objective).not.toBe(ORANGE);
    expect(start.executionContinuation.messages.map(message => message.body)).not.toContain(ORANGE);
    await t.passes();
    const runs = await t.runs();
    expect(runs).toHaveLength(4);
    expect((runs[3]!.contextSnapshot as typeof start).executionContinuation.objective).toBe(ORANGE);
    expect((await t.heard()).orange).toEqual([0, 0, 1]);
  }, 180_000);

  realProcessIt.each(["closes the task", "moves it to another agent", "pauses the agent"])("a person who %s during the wait wins", async what => {
    const t = await task();
    await t.write(VIOLET);
    if (what === "closes the task") await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "done" });
    else if (what === "moves it to another agent") {
      const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Other", role: "engineer", status: "paused", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, assigneeAgentId: other!.id });
    } else {
      // As the page does it: POST /agents/:id/pause.
      await createAgentLifecycle(t.db, { cancelWorkForScope: scope => t.heartbeat.cancelBudgetScopeWork(scope) }).pauseAgent(t.agentId);
      await t.heartbeat.cancelActiveForAgent(t.agentId);
    }
    await writeFile(t.mode, "ok");
    await t.passes();
    expect(sum((await t.heard()).violet)).toBe(0);
    expect((await t.runs()).slice(2).filter(run => run.status === "succeeded" || run.startedAt)).toEqual([]);
  }, 180_000);
});
