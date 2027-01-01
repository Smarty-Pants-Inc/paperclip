import { randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, inArray, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { heartbeatRunEvents, agents, agentTaskSessions, agentWakeupRequests, authUsers, companyMemberships, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issueRecoveryActions, issues, issueThreadInteractions } from "@paperclipai/db";
import { shortenProviderWait } from "../../__tests__/helpers/short-provider-wait.fork.js";
import { describeEmbeddedPostgres, realProcessIt as nativeTest } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createAgentLifecycle } from "../agent-lifecycle.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { returnedMessageMayStart } from "./crash-start-returned.fork.js";
import { CRASH_START_OWED_TEXT, withCrashStartWait } from "./crash-start-waiting.fork.js";
import { completeTerminatedLocalNativeSessionCleanup } from "../../vendor/paperclip-runner/index.js";
import { attentionService } from "../attention.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { savedAnswerWait } from "../question-response-delivery.js";
import { requestTaskRetry } from "../task-retry.js";

// The provider crashed while it opened a saved conversation. The server goes on in it by itself, but only when the files of the fallen
// run are saved. A person who wrote before that lost the conversation, and a Retry fell. Both wait for that start now, and go with it.
// The server tries once. When that start falls too, takes longer than twenty minutes or the conversation is gone, the message is
// answered by itself in a new conversation; nobody has to write again.
// The Stop route's own server part: the same stand-in model as the fixture's, because in the product both are one server.
vi.mock("../heartbeat.js", async original => {
  const real = await original<typeof import("../heartbeat.js")>(), stand = globalThis as { standIn?: unknown };
  return { ...real, heartbeatService: (db: never, options: { nativeSessionBackendFactory?: unknown } = {}) => {
    stand.standIn = options.nativeSessionBackendFactory ?? stand.standIn;
    return real.heartbeatService(db, { ...options, nativeSessionBackendFactory: stand.standIn } as never);
  } };
});
const VIOLET = "Check the violet ledger", ORANGE = "Check the orange ledger";
/** A conversation is told once what a Stop gave back, with the note that it isn't to be done, and a new one is told again. No turn gets it
 * without the note or as a requirement. */
const toldAsStopped = (input: string, text: string, heardBefore = false) => {
  const noted = new RegExp(`\\[Its sender stopped this [^\\]]*\\] (\\[No other message [^\\]]*\\] )?${text}`, "g");
  if (heardBefore) expect(input, "said once in a conversation").not.toMatch(noted);
  else expect(input).toMatch(noted);
  expect(input.replace(noted, ""), "without the note").not.toContain(text);
  expect(input, "as a requirement").not.toMatch(/requirement\\*":\\*"\[Its sender stopped this/);
};
const realProcessIt = inParts(nativeTest, 3);

describeEmbeddedPostgres("a person comes before the server's own start after a crash", () => {
  const crash = piCrashFixture();
  async function personIn({ db, companyId }: Pick<Awaited<ReturnType<typeof crash>>, "db" | "companyId">) {
    const id = randomUUID();
    await db.insert(authUsers).values({ id, name: "Second", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: id, principalType: "user", status: "active", membershipRole: "admin" });
    return id;
  }
  async function task(fault: "exit" | "timeout" = "exit", during: "workspace" | "opening" | "opening-two" | "opening-three" | "opening-four" | undefined = "workspace", asItFalls?: Parameters<typeof crash>[2]) {
    if (fault === "timeout") shortenProviderWait();
    const t = await crash(fault, during, asItFalls);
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
      /** Answers a question of the agent with these words, and wakes it as the route does. */
      async answerCard(body: string, person = t.owner, key = (card: string) => `question-response:${card}`) {
        const about = await this.answeredCard(body, person);
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
          idempotencyKey: key(about.interactionId), payload: { issueId: t.issueId, ...about, mutation: "interaction" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, ...about, wakeReason: "issue_commented", source: "issue.interaction.respond" } });
      },
      async answeredCard(body: string, person: string) {
        const id = randomUUID(), about = { interactionId: id, interactionKind: "ask_user_questions", interactionStatus: "answered", sourceCommentId: null, sourceRunId: t.first.id };
        await t.db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, sourceRunId: t.first.id, createdByAgentId: t.agentId, kind: "ask_user_questions",
          status: "answered", continuationPolicy: "wake_assignee", resolvedByUserId: person, resolvedAt: new Date(),
          payload: { version: 1, questions: [{ id: "which", prompt: "Which one first?", selectionMode: "single", options: [{ id: "it", label: "This one", freeText: true }] }] },
          result: { version: 1, answers: [{ questionId: "which", optionIds: ["it"], otherText: body }] } });
        return about;
      },
      async retry(person = t.owner) {
        const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: person, actorSource: person === t.owner ? "local_implicit" : "session",
          observedRunId: t.crashed.id, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
      },
      person: () => personIn(t),
      /** The fall lies this many minutes back. */
      async age(minutes: number) {
        const at = new Date(Date.now() - minutes * 60_000);
        await t.db.update(heartbeatRuns).set({ finishedAt: at }).where(eq(heartbeatRuns.id, t.crashed.id));
        // The run before it ended earlier still: the order of a task's attempts looks at their ends too.
        await t.db.update(heartbeatRuns).set({ finishedAt: new Date(at.getTime() - 60_000) }).where(eq(heartbeatRuns.id, t.first.id));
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
          // The server's own worker brings these; the plays run without it.
          await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId });
          await t.drain();
        }
        return t.runs();
      } };
  }
  const sum = (times: number[]) => times.reduce((all, one) => all + one, 0);
  type Task = Awaited<ReturnType<typeof task>>;
  async function answeredAnew(t: Task, runs = 4) {
    expect((await t.runs()).length).toBeLessThanOrEqual(runs);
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
    // The conversation is as it was, so the message's own start opens it once more. The provider is still broken then.
    expect((await t.opens()).filter(open => open === t.resume), "one start of the server's own, and one of the message's").toHaveLength(3);
    await answeredAnew(t, 5);
  }, 300_000);

  realProcessIt("the message whose own run crashed first is answered in a new conversation when the server's start falls too", async () => {
    const t = await task("exit", "opening");
    await t.recover("exit");
    await writeFile(t.mode, "ok");
    await t.passes();
    await answeredAnew(t, 5);
    const notices = await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")));
    expect(JSON.stringify(notices), "nobody asked for a new one").toContain("the saved conversation could not be continued");
    // Nothing is left for a person to decide.
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 180_000);

  realProcessIt("another hold of the start that fell, with a cause of its own, stays when the message is answered", async () => {
    const t = await task("exit", "opening");
    await t.recover("exit");
    // The message went on in the saved conversation once by itself, and that start has fallen by now as well. The server's own start is the one before.
    const start = (await t.runs())[2]!, active = async () => (await t.holds()).filter(hold => hold.status === "active");
    const fall = (await t.holds()).find(hold => hold.evidence.runId === start.id && hold.cause === "native_provider_process_crashed");
    expect(fall, "the hold of the fall itself").toBeDefined();
    await writeFile(t.mode, "ok");
    await t.passes(false);
    await answeredAnew(t, 5);
    // The fall's own hold is over, and the server has found since that files of that run are not saved: that is for a person still.
    await t.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date() }).where(eq(issueRecoveryActions.id, fall!.id));
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", cause: "native_workspace_finalization_owner_unverified",
      fingerprint: `files:${start.id}`, ownerType: "board", returnOwnerAgentId: t.agentId, nextAction: "Check the files.", evidence: { runId: start.id } });
    await settleUnrecoverableExecutions(t.db, new Date());
    expect((await active()).map(hold => hold.cause)).toEqual(["native_workspace_finalization_owner_unverified"]);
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
    const may = () => returnedMessageMayStart(t.db, start, t.issueId, { id: randomUUID(), payload: { crashStartReturned: start.id }, requestedByActorId: t.owner });
    const put = (values: Partial<typeof issues.$inferInsert>) => t.db.update(issues).set({ status: "in_progress", assigneeAgentId: t.agentId, ...values }).where(eq(issues.id, t.issueId));
    await put({});
    expect(await may()).toBe(true);
    expect(await returnedMessageMayStart(t.db, start, t.issueId, { id: randomUUID(), payload: { crashStartReturned: t.crashed.id }, requestedByActorId: t.owner }), "of another run").toBe(false);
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
    expect((await t.holds()).filter(hold => hold.status === "active"), "nothing is left for a person to decide").toEqual([]);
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
      message: CRASH_START_OWED_TEXT } });
    for (const minutes of [0, 3, 19]) {
      await t.age(minutes);
      expect(await page(t), `${minutes} minutes after the fall`).toMatchObject({ state: "working", canRetry: false });
      // The words over the task say the same as beside the message, and don't send anybody to Retry.
      const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      const over = await withCrashStartWait(t.db, issue!, await page(t), await getExecutionBlocker(t.db, t.companyId, t.issueId));
      expect(over?.nextAction).toBe(`Your ${who === "Retry" ? "retry" : "message"} is waiting until the last turn is saved. This can take up to 20 minutes. Your agent answers after that. You don't need to do anything.`);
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
  async function pressStop(t: Task, runId: string, userId: string = t.owner) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [t.companyId], source: "local_implicit" }; next(); });
    app.use("/api", agentRoutes(t.db as never, {} as never));
    // As a person does: once more when the run has just changed.
    await expect.poll(async () => (await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({})).status, { timeout: 10_000, interval: 200 }).toBe(200);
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
    // The conversation is as it was, so the message's own start opens it once more. The provider is still broken then.
    expect((await t.opens()).filter(open => open === t.resume), "one start of the server's own, and one of the message's").toHaveLength(3);
    await answeredAnew(t, 5);
  }, 180_000);

  realProcessIt("several messages of one person come once, in their order", async () => {
    const t = await task();
    for (const body of [VIOLET, ORANGE, "Then write the summary."]) await t.write(body);
    await t.recover("ok");
    await t.passes();
    await eachOnce(t, 3);
  }, 180_000);

  realProcessIt.each([["AB", "A"], ["AB", "B"], ["BA", "A"], ["BA", "B"], ["ABC", "A"], ["ABC", "B"], ["ABC", "C"]])(
    "Stop while the saved conversation opens: only the other messages are answered (%s, Stop by %s)", async (order, stop) => {
      const t = await task();
      const people: Record<string, typeof t.owner> = { A: t.owner, B: await t.person() };
      if (order.includes("C")) people.C = await t.person();
      const words: Record<string, string> = { A: VIOLET, B: ORANGE, C: "Check the green ledger" };
      const ids: string[] = [];
      let pressed: Promise<void> | undefined;
      t.edits.beforeResume = async ({ binding: { runId } }) => {
        t.edits.beforeResume = undefined;
        for (const writer of order) ids.push(await t.write(words[writer]!, people[writer]!));
        pressed = pressStop(t, runId, people[stop]!);
        await expect.poll(async () => (await t.runs()).find(run => run.id === runId)?.resultJson, { timeout: 20_000 })
          .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
      };
      await t.recover("ok");
      await pressed;
      const runs = await t.passes(true, 5);
      const wakes = await t.wakes(), inputs = (await t.inputs()).slice(1), took = (await t.took()).slice(3);
      const expected = [...order].filter(writer => writer !== stop);
      expect(runs[2]?.resultJson?.personStop).toMatchObject({ returned: [ids[order.indexOf(stop)]] });
      expect(took.flat()).toEqual(expected.map(writer => order.indexOf(writer) + 1));
      expect(await t.waiting()).toEqual([]);
      expect(inputs).toHaveLength(took.length);
      for (const [index, messages] of took.entries()) {
        const run = runs[index + 3]!;
        expect(run.status).toBe("succeeded");
        const writers = messages.map(number => order[number - 1]!);
        expect(writers.map(writer => people[writer])).toContain(wakes.find(wake => wake.id === run.wakeupRequestId)?.requestedByActorId);
        for (const writer of writers) expect(inputs[index]).toContain(words[writer]!);
        toldAsStopped(inputs[index]!, words[stop]!, index > 0 && run.nativeSessionId === runs[index + 2]!.nativeSessionId);
      }
    }, 240_000);

  realProcessIt.each(["opening", "falling", "another waiting"])("the fallen run carried two messages: Stop returns a third, and neither later turn is asked to do it (%s)", async when => {
    const t = await task("exit", "opening-two"), third = await t.person(), fourth = await t.person();
    const more = "Check the amber ledger";
    expect((await t.took())[1]).toEqual([1, 2]);
    const text = "Check the green ledger";
    let pressed: Promise<void> | undefined, returned: string | undefined;
    t.edits.beforeResume = async ({ binding: { runId } }) => {
      if (pressed) return writeFile(t.mode, "ok");
      returned = await t.write(text, third);
      if (when === "another waiting") await t.write(more, fourth);
      pressed = pressStop(t, runId, third);
      await expect.poll(async () => (await t.runs()).find(run => run.id === runId)?.resultJson, { timeout: 20_000 })
        .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
    };
    await t.recover(when === "falling" ? "exit" : "ok");
    await pressed;
    t.edits.beforeResume = undefined;
    await writeFile(t.mode, "ok");
    const runs = await t.passes(true, 6);
    expect(runs[2]?.resultJson?.personStop).toMatchObject({ returned: [returned] });
    await answered(t, 1, 2);
    expect((await t.took()).slice(3)).toEqual(when === "another waiting" ? [[1], [2], [4]] : [[1], [2]]);
    const inputs = (await t.inputs()).slice(1);
    expect(inputs).toHaveLength(when === "another waiting" ? 3 : 2);
    expect(inputs[0]).toContain(VIOLET);
    expect(inputs[1]).toContain(ORANGE);
    if (when === "another waiting") expect(inputs.map(input => input.includes(more))).toEqual([false, false, true]);
    for (const [index, turn] of inputs.entries()) toldAsStopped(turn, text, index > 0 && runs[index + 3]!.nativeSessionId === runs[index + 2]!.nativeSessionId);
  }, 240_000);

  realProcessIt("a message returned during the wait is told to the next writer's turns as stopped, even on a later start", async () => {
    const t = await task("exit", "opening-two");
    const [first, second] = await t.db.select().from(issueComments)
      .where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "user"))).orderBy(asc(issueComments.createdAt));
    await pressStop(t, t.crashed.id, first!.authorUserId!);
    await writeFile(t.mode, "ok");
    const runs = await t.passes(true, 5);
    expect(runs[1]?.resultJson?.personStop).toMatchObject({ returned: [first!.id] });
    await answered(t, 2);
    expect((await t.inputs()).at(-1)).toContain(ORANGE);
    const again = async (writer: typeof t.owner, body: string) => {
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      const id = await t.write(body, writer, { forceFreshSession: true, explicitFreshSession: true });
      const run = (await t.passes()).at(-1)!;
      expect(run.status).toBe("succeeded");
      expect(run.contextSnapshot?.wakeCommentId).toBe(id);
      return run;
    };
    await again(second!.authorUserId as typeof t.owner, "Check February too.");
    const turns = (await t.inputs()).slice(1);
    expect(turns).toHaveLength(2);
    for (const input of turns) toldAsStopped(input, VIOLET);
    // A fresh send is a new message even when the words have not changed.
    await again(t.owner, VIOLET);
    expect((await t.inputs()).at(-1)).toContain(VIOLET);
  }, 240_000);

  realProcessIt.each(["cap", "accepted-then-failed"])("a later turn after %s is still told that the returned message was stopped", async fault => {
    const t = await task(), second = await t.person();
    let hit = false;
    t.edits.duringSetup = async () => {
      const run = (await t.runs()).findLast(run => run.status === "running");
      const wake = (await t.wakes()).find(wake => wake.id === run?.wakeupRequestId);
      if (!hit && wake?.requestedByActorId === second) { hit = true; await writeFile(t.mode, fault); }
      else if (hit) await writeFile(t.mode, "ok");
    };
    let pressed: Promise<void> | undefined;
    t.edits.beforeResume = async ({ binding: { runId } }) => {
      t.edits.beforeResume = undefined;
      await t.write(VIOLET);
      await t.write(ORANGE, second);
      pressed = pressStop(t, runId);
      await expect.poll(async () => (await t.runs()).find(run => run.id === runId)?.resultJson, { timeout: 20_000 })
        .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
    };
    await t.recover("ok");
    await pressed;
    await t.passes(true, 3);
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
    await t.passes(true, 3);
    expect(hit).toBe(true);
    const inputs = (await t.inputs()).slice(1);
    expect(inputs).toHaveLength(2);
    expect(inputs[0]).toContain(ORANGE);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", responsibleUserId: second });
    for (const turn of inputs) toldAsStopped(turn, VIOLET);
  }, 240_000);

  // Pressed before the start falls, and before it would have gone on. What went back to the person who stopped is no later turn's work.
  realProcessIt.each([["first", "exit"], ["last", "exit"], ["first", "ok"], ["last", "ok"]] as const)("a Stop while the start opens gives its own message back, and only the other person's is answered (written %s, start: %s)", async (order, start) => {
    const t = await task(), second = await t.person();
    let pressed: Promise<void> | undefined, hers: string | undefined;
    t.edits.beforeResume = async ({ binding: { runId } }) => {
      if (pressed) return writeFile(t.mode, "ok");
      if (order === "first") hers = await t.write(VIOLET);
      await t.write(ORANGE, second);
      if (order === "last") hers = await t.write(VIOLET);
      pressed = pressStop(t, runId);
      await expect.poll(async () => (await t.runs()).find(run => run.id === runId)?.resultJson, { timeout: 20_000 })
        .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
    };
    await t.recover(start);
    await pressed;
    t.edits.beforeResume = undefined;
    await writeFile(t.mode, "ok");
    const back = async () => (await t.runs())[2]?.resultJson?.personStop as { userId: string; returned: string[] };
    // Exactly her own message, word for word, before any pass of the server. Nothing of hers waits any more.
    expect(await back()).toMatchObject({ userId: t.owner });
    expect((await back()).returned).toEqual([hers]);
    expect(await t.db.select({ body: issueComments.body, author: issueComments.authorUserId }).from(issueComments)
      .where(inArray(issueComments.id, (await back()).returned))).toEqual([{ body: VIOLET, author: t.owner }]);
    expect((await t.waiting()).map(wake => wake.requestedByActorId)).not.toContain(t.owner);
    const runs = await t.passes(true, 7);
    expect(runs[3]).toMatchObject({ status: "succeeded", responsibleUserId: second });
    expect((await t.took()).slice(3)).toEqual([[order === "first" ? 2 : 1]]);
    expect(await t.waiting()).toEqual([]);
    // Then the other person writes once more, and the agent gets the task's whole talk. Hers is there as stopped, then and now.
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const later = await t.write("Check February too.", second, { forceFreshSession: true, explicitFreshSession: true });
    expect((await t.passes()).at(-1)).toMatchObject({ status: "succeeded", responsibleUserId: second, contextSnapshot: { wakeCommentId: later } });
    const inputs = (await t.inputs()).slice(1);
    expect(inputs).toHaveLength(2);
    expect(inputs[1]).toContain("Check February too.");
    for (const input of inputs) {
      expect(input).toContain(ORANGE);
      toldAsStopped(input, VIOLET);
    }
    expect((await back()).returned).toEqual([hers]);
    expect(await t.waiting()).toEqual([]);
  }, 240_000);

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

  realProcessIt.each([true, false])("a card answered during recovery reaches just its own turn (separate wake: %s)", async separate => {
    const t = await task();
    if (separate) await t.answerCard(ORANGE);
    else await t.answeredCard(ORANGE, t.owner);
    await t.recover("ok");
    const runs = await t.passes(true, 5);
    expect(await t.waiting()).toEqual([]);
    expect(runs.slice(2).map(run => run.status)).toEqual(separate ? ["succeeded", "succeeded"] : ["succeeded"]);
    expect((await t.inputs()).map(input => input.includes(ORANGE))).toEqual(separate ? [false, false, true] : [false, true]);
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

  // The start is recorded, but nobody has written its run yet. Whoever took its place would carry the words of everybody who waits.
  realProcessIt.each(["message", "Retry"])("another person's %s between the recorded start and its run carries nobody else's words", async who => {
    const t = await task();
    const second = await t.person();
    await t.write(VIOLET);
    await writeFile(t.mode, "ok");
    await settleUnrecoverableExecutions(t.db, new Date());
    if (who === "message") await t.write(ORANGE, second);
    else await t.retry(second);
    await t.drain();
    expect(await t.runs(), "it waits for the server's own start").toHaveLength(2);
    await t.passes();
    const { violet, orange } = await t.heard();
    expect(violet.filter((times, turn) => times > 0 && orange[turn]! > 0 && turn === violet.findIndex(Boolean)), "both persons' words first heard in one run").toEqual([]);
    expect(sum(violet)).toBeGreaterThan(0);
    await answered(t, 1, ...(who === "message" ? [2] : []));
  }, 180_000);

  realProcessIt.each(["the same person", "another person"])("a message of %s, written while the server's own start opens, is answered when that start falls too", async who => {
    const t = await task("exit", "opening");
    const person = who === "another person" ? await t.person() : t.owner;
    let written = false;
    t.edits.beforeResume = async () => { if (!written) { written = true; await t.write(ORANGE, person); } };
    await t.recover("exit");
    t.edits.beforeResume = undefined;
    expect(written).toBe(true);
    await writeFile(t.mode, "ok");
    await t.passes();
    expect(sum((await t.heard()).orange)).toBeGreaterThanOrEqual(1);
    expect(await t.waiting()).toEqual([]);
    const runs = await t.runs(), took = await t.took();
    const all = took.filter((_, run) => runs[run]!.status === "succeeded").flat();
    expect([...all].sort(), "every message once").toEqual([1, 2]);
    await onePersonEach(t);
    expect((await t.opens()).filter(open => open.startsWith("thread/start"))).toHaveLength(t.before + 1);
  }, 180_000);

  /** No run took in the words of two persons. */
  async function onePersonEach(t: Task) {
    const written = (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "user"))).orderBy(asc(issueComments.createdAt)));
    for (const run of await t.took()) expect(new Set(run.map(message => written[message - 1]!.authorUserId)).size, JSON.stringify(await t.took())).toBeLessThanOrEqual(1);
  }

  /** Every message that waited has been answered once, by a run that ended well. */
  async function answered(t: Task, ...messages: number[]) {
    const runs = await t.runs(), took = await t.took();
    const heard = took.filter((_, run) => runs[run]!.status === "succeeded").flat();
    for (const message of messages) expect(heard.filter(one => one === message), `message ${message} in ${JSON.stringify({ took, status: runs.map(run => run.errorCode ?? run.status) })}`).toHaveLength(1);
    expect((await t.waiting()).map(wake => (wake.payload as any).executionWait)).toEqual([]);
  }

  // The Runner writes "turn.submitted" before the provider has the turn. What only waited was in no turn, whatever became of that start.
  realProcessIt.each(["one person", "two persons", "the first run's own message too"])("the server's start falls as its first turn goes out: what waited is answered (%s)", async who => {
    const own = who === "the first run's own message too";
    const t = await task("exit", own ? "opening" : "workspace");
    await t.write(own ? ORANGE : VIOLET);
    if (who === "two persons") await t.write(ORANGE, await t.person());
    // Closing the conversation reports that the provider ended with a turn open; the run has fallen all the same.
    await t.recover("exit-turn").catch(error => { if (!/did not durably suspend|command_journal_full/.test(String(error))) throw error; });
    await writeFile(t.mode, "ok");
    // The server tries the same start once more by its own clock, and that is refused: only then has it fallen for good.
    const start = (await t.runs())[2]!;
    await t.heartbeat.recoverNativeRunsAfterRestart(new Date(Date.now() + 600_000), [start.id]);
    await t.drain();
    // The next run waits until the ended provider is proven gone. Its number stands in the Runner's own journal, which this fixture keeps elsewhere.
    completeTerminatedLocalNativeSessionCleanup({ companyId: t.companyId, runId: start.id, runnerInstanceId: start.runnerInstanceId! });
    await t.passes(true, 5);
    await answered(t, ...(own ? [2] : who === "two persons" ? [1, 2] : [1]));
    await onePersonEach(t);
    // The model may have read what that start carried itself: that stays a person's to decide.
    expect((await t.holds()).filter(hold => hold.status === "active").map(hold => hold.ownerType)).toEqual(own ? ["board"] : []);
  }, 240_000);

  // Both come back, one request each. The fallen run names them both, but each new run carries one person's words only.
  realProcessIt.each(["exit", "timeout"] as const)("the run that crashed carried the messages of two persons, and the server's start falls too (%s): each is answered once, in a run of its own", async fault => {
    const t = await task("exit", "opening-two");
    expect((await t.took())[1], "one run took both in").toEqual([1, 2]);
    // The provider is well again from the new conversation on.
    t.edits.afterOpen = () => writeFile(t.mode, "ok");
    await t.recover(fault);
    await t.passes();
    await answered(t, 1, 2);
    expect((await t.took()).slice(3)).toEqual([[1], [2]]);
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "failed", "succeeded", "succeeded"]);
    const { violet, orange } = await t.heard();
    expect({ violet: sum(violet), first: violet.findIndex(Boolean) < orange.findIndex(Boolean), orange: sum(orange) }).toMatchObject({ first: true, orange: 1 });
    expect((await t.holds()).filter(hold => hold.status === "active"), "nothing is left for a person to decide").toEqual([]);
  }, 240_000);

  // A Stop holds back the words of the person who pressed it, and nobody else's.
  realProcessIt.each([["during the wait", false], ["during the wait", true], ["while the server's own start opens", false], ["while the server's own start opens", true],
    ["while the server's own start falls", false], ["while the first run falls", false]] as const)("another person's Stop %s: the message is answered (the other one wrote too: %s)", async (when, both) => {
    const t = await task();
    const second = await t.person();
    await t.write(VIOLET);
    if (both) await t.write(ORANGE, second);
    const mark = (runId: string) => t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      personStop: { requestedAt: new Date().toISOString(), userId: second } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
    if (when === "during the wait") await pressStop(t, t.crashed.id, second);
    else if (when === "while the first run falls") await mark(t.crashed.id);
    else {
      let pressed: Promise<void> | undefined;
      t.edits.beforeResume = async execution => {
        if (pressed) return;
        const falls = when === "while the server's own start falls";
        pressed = falls ? mark(execution.binding.runId).then(() => undefined) : pressStop(t, execution.binding.runId, second);
        if (falls) return void await pressed;
        await expect.poll(async () => (await t.runs()).find(run => run.id === execution.binding.runId)!.resultJson, { timeout: 20_000 })
          .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
      };
      await t.recover(when === "while the server's own start falls" ? "exit" : "ok");
      await pressed;
      t.edits.beforeResume = undefined;
    }
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    await answered(t, 1);
    expect((await t.took()).filter((_, run) => run > 2).flat(), "the words of the one who pressed").not.toContain(2);
  }, 240_000);

  // The same for what the fallen run carried itself: no other request of it is saved, and the start that would have brought it is ended.
  realProcessIt.each([["during the wait", "the one who wrote first"], ["during the wait", "the one who wrote second"], ["during the wait", "somebody who wrote nothing"],
    ["while the run falls", "the one who wrote first"], ["while the run falls", "the one who wrote second"], ["while the run falls", "somebody who wrote nothing"],
  ] as const)("the run that crashed carried messages, and Stop is pressed %s by %s: everybody else's message is answered", async (when, who) => {
    const both = who !== "somebody who wrote nothing";
    const t = await task("exit", both ? "opening-two" : "opening");
    expect((await t.took())[1], "that run took them in").toEqual(both ? [1, 2] : [1]);
    const [first, second] = (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "user")))
      .orderBy(asc(issueComments.createdAt))).map(comment => comment.authorUserId!);
    const stopper = who === "the one who wrote first" ? first! : who === "the one who wrote second" ? second! : await t.person();
    if (when === "during the wait") await pressStop(t, t.crashed.id, stopper);
    else await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      personStop: { requestedAt: new Date().toISOString(), userId: stopper } })}::jsonb` }).where(eq(heartbeatRuns.id, t.crashed.id));
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    await answered(t, who === "the one who wrote first" ? 2 : 1);
    const later = (await t.took()).slice(2);
    expect(later, "one run, and nobody's words but that person's").toEqual([[who === "the one who wrote first" ? 2 : 1]]);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
    // Its own person goes on in the saved conversation, as with a message that waited.
    if (!both) expect((await t.runs()).at(-1)!.nativeSessionId).toBe(t.first.nativeSessionId);
  }, 240_000);

  // Each of them is owed an answer of their own, however many they are, and whether or not the answers before it finished the task.
  realProcessIt.each(([["three", "somebody who wrote nothing"], ["four", "somebody who wrote nothing"], ["four", "the one who wrote second"]] as const).flatMap(([many, who]) =>
    (["during the wait", "while the run falls"] as const).flatMap(when => (["finishes the task", "leaves the task open"] as const).map(turn => [many, who, when, turn] as const))))(
    "the run that crashed carried the messages of %s persons, and %s presses Stop %s: everybody else is answered once, when each turn %s", async (many, who, when, turn) => {
    const all = Array.from({ length: many === "three" ? 3 : 4 }, (_, at) => at + 1), t = await task("exit", `opening-${many}`), second = who === "the one who wrote second";
    const writers = (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "user"))).orderBy(asc(issueComments.createdAt)));
    const stopper = second ? writers[1]!.authorUserId! : await t.person(), owed = all.filter(message => !second || message !== 2);
    expect((await t.took())[1], "that run took them in").toEqual(all);
    t.edits.everyTurnLeavesOpen = turn === "leaves the task open";
    if (when === "during the wait") await pressStop(t, t.crashed.id, stopper);
    else await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      personStop: { requestedAt: new Date().toISOString(), userId: stopper } })}::jsonb` }).where(eq(heartbeatRuns.id, t.crashed.id));
    await writeFile(t.mode, "ok");
    await t.passes(true, all.length + 2);
    await answered(t, ...owed);
    expect((await t.took()).slice(2), "a run for each of them, in the order they wrote").toEqual(owed.map(message => [message]));
    expect(await t.status()).toBe(turn === "finishes the task" ? "done" : "in_review");
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 300_000);

  // A Stop is the word of the person who pressed it. It does not start again what another person had set aside or given to another agent.
  realProcessIt.each((["backlog", "blocked", "done", "handed over"] as const).flatMap(to => ([["carried", "during the wait"], ["carried", "while the run falls"], ["waited", "during the wait"]] as const)
    .map(([what, when]) => [to, what, when] as const)))("a person had set the task to %s when somebody else stops the server's start: nothing starts (the messages were %s, Stop %s)", async (to, what, when) => {
    const t = await task("exit", what === "carried" ? "opening-two" : "opening"), stopper = await t.person();
    if (what === "waited") await t.write(ORANGE, await t.person());
    const read = async () => { const [row] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)); return { status: row!.status, version: row!.statusVersion, agent: row!.assigneeAgentId }; };
    if (to === "handed over") {
      const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Other", role: "engineer", status: "paused", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
      await t.db.update(issues).set({ assigneeAgentId: other!.id }).where(eq(issues.id, t.issueId));
    } else await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: to, ...(to === "blocked"
      ? { unblockDescriptor: { owner: { userId: t.owner }, action: "Wait for the April report." } } : {}) } as never);
    const asSet = await read();
    if (when === "during the wait") await pressStop(t, t.crashed.id, stopper);
    else await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
      personStop: { requestedAt: new Date().toISOString(), userId: stopper } })}::jsonb` }).where(eq(heartbeatRuns.id, t.crashed.id));
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    expect({ now: await read(), runs: (await t.runs()).map(run => run.errorCode ?? run.status) }).toEqual({ now: asSet, runs: ["succeeded", "native_provider_process_crashed"] });
    // What the fallen run carried for a task that a person blocked or closed while it fell is not queued again: it stays in the task.
    if (to === "handed over" || to !== "backlog" && when === "while the run falls") return;
    // Both are still saved, and are answered as soon as a person sets the task going again.
    expect((await t.waiting()).length).toBe(2);
    await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "todo" } as never);
    await t.passes(true, 5);
    await answered(t, 1, 2);
    expect((await t.took()).slice(2), "a run for each of them").toEqual([[1], [2]]);
  }, 300_000);

  realProcessIt.each(["message", "answer to a card"])("the files of the fallen run are saved already, and another person's Stop ends the wait: the %s that waited is answered", async what => {
    const t = await task("exit", "opening"), second = await t.person();
    if (what === "message") await t.write(ORANGE); else await t.answerCard(ORANGE, t.owner, card => `interaction:${card}:answered`);
    expect((await t.waiting()).map(wake => (wake.payload as any).executionWait.reason)).toEqual(["crash_continuation_pending"]);
    await pressStop(t, t.crashed.id, second);
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    expect((await t.waiting()).map(wake => (wake.payload as any).executionWait)).toEqual([]);
    const { violet, orange } = await t.heard();
    expect([sum(violet) > 0, sum(orange) > 0], "what the run carried, and what waited").toEqual([true, true]);
  }, 240_000);

  // An answer to a card has no message of its own. It waits like one, and comes back like one.
  realProcessIt.each(["alone", "alone, and so does the start it gets", "with nothing left to save", "with nothing left to save and another answer", "beside a message", "and somebody else stops that start as it falls", "and the person who answered stops that start as it falls"])(
    "a card is answered during the wait, and the server's start falls too (%s)", async how => {
    // With nothing left to save the first run had a message, which the server's start takes along.
    const hasMessage = how.startsWith("with nothing left to save"), anotherAnswer = how.endsWith("and another answer");
    const t = await task("exit", hasMessage ? "opening" : "workspace"), second = await t.person();
    const extra = "Check the blue ledger";
    await t.answerCard(ORANGE);
    if (how === "beside a message") await t.write(VIOLET);
    expect((await t.waiting()).map(wake => (wake.payload as any).executionWait.reason)).toEqual(how === "beside a message" ? ["crash_continuation_pending", "crash_continuation_pending"] : ["crash_continuation_pending"]);
    t.edits.beforeResume = async execution => {
      const start = (await t.runs()).findIndex(run => run.id === execution.binding.runId);
      if (start === 2 && how.includes("stops")) await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
        personStop: { requestedAt: new Date().toISOString(), userId: how.includes("somebody else") ? second : t.owner } })}::jsonb` }).where(eq(heartbeatRuns.id, execution.binding.runId));
      // The provider works again from the start after the server's own.
      if (start > 2 && how !== "alone, and so does the start it gets") await writeFile(t.mode, "ok");
      // The older message's opening is prepared. This other answer has no wake, so the next turn must give the full history.
      if (start === 3 && anotherAnswer) await t.answeredCard(extra, t.owner);
    };
    await t.recover("exit");
    if (!anotherAnswer) t.edits.beforeResume = undefined;
    await writeFile(t.mode, "ok");
    const fallen = how === "alone, and so does the start it gets" ? 4 : 3;
    await t.passes(true, 5);
    t.edits.beforeResume = undefined;
    const { violet, orange } = await t.heard(), later = (await t.runs()).slice(fallen);
    if (how.includes("the person who answered")) {
      expect([sum(orange), later.filter(run => run.startedAt), (await t.waiting()).length], "it stays, and is not lost").toEqual([0, [], 1]);
      return;
    }
    expect((await t.waiting()).map(wake => (wake.payload as any).executionWait)).toEqual([]);
    if (hasMessage) {
      // The older message gets its turn before the answer's own. The answer must wait for that turn.
      expect([(await t.took()).slice(fallen).flat(), later.map(run => [run.status, run.contextSnapshot?.interactionId !== undefined])]).toEqual([[1], [["succeeded", false], ["succeeded", true]]]);
      expect(orange.map(Boolean)).toEqual([false, false, true]);
      if (anotherAnswer) expect((await t.inputs()).map(input => input.includes(extra))).toEqual([false, false, true]);
      else expect(sum(violet)).toBe(1);
      return;
    }
    expect(orange.filter(Boolean), "the answer reaches the agent, in one turn").toHaveLength(1);
    expect(later.map(run => run.status), "one start").toEqual(["succeeded"]);
    if (how === "beside a message") expect([(await t.took())[fallen], sum(violet)], "and the message goes with it").toEqual([[1], 1]);
    expect(later[0]!.nativeSessionId === t.first.nativeSessionId, "in the saved conversation as long as that was not tried a third time").toBe(how !== "alone, and so does the start it gets");
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 240_000);

  realProcessIt("the run that crashed brought the answer to a card, and somebody else stops the server's start: the answer reaches the agent", async () => {
    const t = await task("exit", "opening"), second = await t.person();
    // The fallen run as it is saved when an answer started it, and not a message.
    const about = await t.answeredCard(ORANGE, t.owner);
    await t.db.update(agentWakeupRequests).set({ payload: { issueId: t.issueId, ...about, mutation: "interaction" } }).where(eq(agentWakeupRequests.runId, t.crashed.id));
    await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`(${heartbeatRuns.contextSnapshot} - 'wakeCommentId' - 'wakeCommentIds' - 'commentId') || ${JSON.stringify(about)}::jsonb` }).where(eq(heartbeatRuns.id, t.crashed.id));
    await t.db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.issueId, t.issueId));
    await pressStop(t, t.crashed.id, second);
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    expect([(await t.heard()).orange.filter(Boolean).length, (await t.waiting()).length, (await t.runs()).map(run => run.status)]).toEqual([1, 0, ["succeeded", "failed", "succeeded"]]);
  }, 240_000);

  // Another server can take a run over whose turn has begun. When that one falls as it opens the conversation again, the run ends as if it had fallen
  // there, but its turn has the answer.
  realProcessIt.each([["no turn had taken it", 1], ["its turn had taken it", 0]] as const)("the run that crashed brought the answer to a card, and the server's start falls too: %s, so it comes back %i times", async (_what, times) => {
    const t = await task("exit", "opening"), about = await t.answeredCard(ORANGE, t.owner);
    await t.db.update(agentWakeupRequests).set({ payload: { issueId: t.issueId, ...about, mutation: "interaction" } }).where(eq(agentWakeupRequests.runId, t.crashed.id));
    await t.db.update(heartbeatRuns).set({ contextSnapshot: sql`(${heartbeatRuns.contextSnapshot} - 'wakeCommentId' - 'wakeCommentIds' - 'commentId') || ${JSON.stringify(about)}::jsonb` }).where(eq(heartbeatRuns.id, t.crashed.id));
    await t.db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.issueId, t.issueId));
    t.edits.beforeResume = async execution => {
      const start = (await t.runs()).findIndex(run => run.id === execution.binding.runId);
      // The provider works again from the start after the server's own.
      if (start > 2) await writeFile(t.mode, "ok");
      if (start === 2 && !times) await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: t.crashed.id, seq: 90_000, eventType: "turn.accepted", payload: {} });
    };
    await t.recover("exit");
    t.edits.beforeResume = undefined;
    const back = (await t.wakes()).filter(wake => (wake.payload as any)?.interactionId === about.interactionId && (wake.payload as any).crashStartReturned);
    expect((await t.runs()).map(run => run.errorCode).slice(1, 3), "both fell").toEqual(["native_provider_process_crashed", "native_provider_process_crashed"]);
    expect(back).toHaveLength(times);
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    expect((await t.heard()).orange.filter(Boolean)).toHaveLength(times);
  }, 240_000);

  realProcessIt("the server's start falls too: a waiting message is answered, and an answer that an earlier Stop holds stays where it is", async () => {
    const t = await task(), second = await t.person(), about = await t.answeredCard(ORANGE, t.owner);
    const [held] = await t.db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: t.owner,
      payload: { issueId: t.issueId, ...about, mutation: "interaction", executionWait: savedAnswerWait } }).returning();
    await t.write(VIOLET, second);
    await t.recover("exit");
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    const heard = await t.heard();
    expect({ message: sum(heard.violet), answer: sum(heard.orange) }).toEqual({ message: 1, answer: 0 });
    expect((await t.wakes()).find(wake => wake.id === held!.id)).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { executionWait: savedAnswerWait } });
  }, 240_000);

  realProcessIt("a Retry pressed while the server's own start opens goes on when that start falls too", async () => {
    const t = await task();
    let pressed: Promise<unknown> | undefined;
    t.edits.beforeResume = async () => { await (pressed ??= t.retry().catch(error => error)); };
    await t.recover("exit");
    const refused = await pressed;
    t.edits.beforeResume = undefined;
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    expect(await t.waiting()).toEqual([]);
    if (!(refused instanceof Error)) expect((await t.runs()).at(-1)!.status).toBe("succeeded");
  }, 240_000);

  realProcessIt("one person presses Stop, writes, and another one presses Stop: the message is answered", async () => {
    const t = await task();
    const second = await t.person();
    const presses: Promise<void>[] = [];
    const stopped = (runId: string) => expect.poll(async () => (await t.runs()).find(run => run.id === runId)!.resultJson, { timeout: 20_000 })
      .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
    t.edits.beforeResume = async execution => {
      if (presses.length) return;
      const runId = execution.binding.runId;
      presses.push(pressStop(t, runId));
      await stopped(runId);
      await t.write(VIOLET);
      presses.push(pressStop(t, runId, second));
      await new Promise(resolve => setTimeout(resolve, 500));
    };
    await t.recover("ok");
    await Promise.all(presses);
    t.edits.beforeResume = undefined;
    await t.passes();
    await answered(t, 1);
  }, 180_000);

  realProcessIt.each(["blocked", "backlog"] as const)(
    "a person sets the task to %s while the server's own start opens: the message that came back waits, and the task stays so", async to => {
    const t = await task("exit", "opening");
    const read = async () => { const [row] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)); return { status: row!.status, version: row!.statusVersion }; };
    let asSet: Awaited<ReturnType<typeof read>> | undefined;
    const set = async () => {
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: to, ...(to === "blocked"
        ? { unblockDescriptor: { owner: { userId: t.owner }, action: "Wait for the April report." } } : {}) } as never);
      asSet = await read();
    };
    t.edits.beforeResume = async () => { t.edits.beforeResume = undefined; await set(); };
    await t.recover("exit");
    await writeFile(t.mode, "ok");
    await t.passes();
    expect({ now: await read(), heard: sum((await t.heard()).violet) }).toEqual({ now: asSet, heard: 0 });
    expect(await t.waiting(), "it is still saved").toHaveLength(1);
  }, 180_000);

  realProcessIt("another person's /new during the wait carries only their own words, and the message that waits is answered in a run of its own", async () => {
    const t = await task();
    const second = await t.person();
    await t.write(VIOLET);
    await writeFile(t.mode, "ok");
    await t.write("/new", second, { forceFreshSession: true });
    await t.drain();
    await t.passes();
    await answered(t, 1, 2);
    await onePersonEach(t);
  }, 180_000);

  /** Another person stops the server's own start while it opens the conversation. */
  async function stoppedByOther(t: Task, second: string, then?: () => void) {
    let pressed: Promise<void> | undefined;
    t.edits.beforeResume = async execution => {
      if (pressed) return;
      pressed = pressStop(t, execution.binding.runId, second);
      await expect.poll(async () => (await t.runs()).find(run => run.id === execution.binding.runId)!.resultJson, { timeout: 20_000 })
        .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
      then?.();
    };
    await t.recover("ok");
    await pressed;
    t.edits.beforeResume = undefined;
  }

  realProcessIt.each(["and the run is cancelled", "and the run falls first"])("another person stops again before the message's own first turn, %s: it is not answered twice", async how => {
    const t = await task();
    const second = await t.person();
    await t.write(VIOLET);
    let pressed: Promise<void> | undefined;
    t.edits.duringSetup = async () => {
      const run = (await t.runs())[3];
      if (!run || pressed) return;
      // The press is recorded first and the cancellation after it: the run can fall in between.
      pressed = how === "and the run is cancelled" ? pressStop(t, run.id, second) : t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({
        personStop: { requestedAt: new Date().toISOString(), userId: second } })}::jsonb` }).where(eq(heartbeatRuns.id, run.id)).then(() => undefined);
      await expect.poll(async () => (await t.runs())[3]!.resultJson, { timeout: 20_000 }).toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
    };
    await stoppedByOther(t, second);
    await t.passes();
    expect(pressed, "the message had started").toBeDefined();
    await pressed;
    await t.passes();
    // Nor by the server's own clock.
    const again = (await t.runs())[3]!;
    await t.heartbeat.recoverNativeRunsAfterRestart(new Date(Date.now() + 600_000), [again.id]);
    await t.passes();
    const runs = await t.runs(), heard = sum((await t.heard()).violet);
    expect(["cancelled", "failed"]).toContain(runs[3]!.status);
    // When the Stop reaches this start only as it ends, the server's general recovery can start the task once more. The message is answered
    // then: once, for the Stop is not its author's. Nothing starts after that.
    expect([runs.length, heard]).toEqual(runs.length === 4 ? [4, 0] : [5, 1]);
  }, 180_000);

  realProcessIt.each(["during the wait", "as it goes by itself after another person's Stop"])("'Send now' %s: the message is answered once", async when => {
    const t = await task();
    await t.write(VIOLET);
    await writeFile(t.mode, "ok");
    const wake = (await t.waiting())[0]!;
    // What the route saves for a queue without a live run, and then does.
    const sendNow = async () => {
      await t.db.update(agentWakeupRequests).set({ updatedAt: new Date(), payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({
        queuedCommentInterrupt: { actorId: t.owner, requestedAt: new Date().toISOString() } })}::jsonb` }).where(and(eq(agentWakeupRequests.id, wake.id), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await t.heartbeat.resumeQueuedCommentInterrupt(t.companyId, wake.id, { retryCleanup: true });
    };
    if (when === "during the wait") await Promise.all([t.passes(), sendNow()]);
    else {
      let sent: Promise<void> | undefined;
      await stoppedByOther(t, await t.person(), () => { sent = (async () => { for (let press = 0; press < 10; press++) { await sendNow(); await new Promise(resolve => setTimeout(resolve, 100)); } })(); });
      await sent;
    }
    await t.passes();
    await answered(t, 1);
  }, 180_000);

  /** Runs that ended well after the first turn, and in which conversation. */
  const answersIn = async (t: Task) => (await t.runs()).slice(1).filter(run => run.status === "succeeded").map(run => run.nativeSessionId === t.first.nativeSessionId ? "saved" : "new");

  realProcessIt.each(["waited", "was carried"])("the server's start falls while the conversation opens: the message that %s goes on in the saved conversation", async how => {
    const t = await task("exit", how === "waited" ? "workspace" : "opening");
    if (how === "waited") await t.write(VIOLET);
    // The provider works again from the start after the server's own. The message starts by itself, as soon as that one has fallen.
    t.edits.beforeResume = async execution => { if ((await t.runs()).findIndex(run => run.id === execution.binding.runId) > 2) await writeFile(t.mode, "ok"); };
    await t.recover("exit");
    await t.passes();
    await answered(t, 1);
    expect(await answersIn(t)).toEqual(["saved"]);
    expect((await t.opens()).filter(open => open === t.resume)).toHaveLength(3);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
  }, 240_000);

  realProcessIt.each(["waited", "was carried"])("the start that the message gets falls as well: the message that %s is answered in a new conversation, and the saved one is not tried a fourth time", async how => {
    const t = await task("exit", how === "waited" ? "workspace" : "opening");
    if (how === "waited") await t.write(VIOLET);
    await t.recover("exit");
    // Only a saved conversation is refused in this mode: a new one opens.
    await t.passes(true, 5);
    await writeFile(t.mode, "ok");
    await t.passes();
    await answered(t, 1);
    expect(await answersIn(t)).toEqual(["new"]);
    expect((await t.opens()).filter(open => open === t.resume)).toHaveLength(3);
  }, 240_000);

  realProcessIt("the server's start falls after its turn went out: a new conversation answers", async () => {
    const t = await task();
    await t.write(VIOLET);
    await t.recover("exit-turn").catch(error => { if (!/did not durably suspend|command_journal_full/.test(String(error))) throw error; });
    await writeFile(t.mode, "ok");
    const start = (await t.runs())[2]!;
    await t.heartbeat.recoverNativeRunsAfterRestart(new Date(Date.now() + 600_000), [start.id]);
    await t.drain();
    completeTerminatedLocalNativeSessionCleanup({ companyId: t.companyId, runId: start.id, runnerInstanceId: start.runnerInstanceId! });
    await t.passes(true, 5);
    await answered(t, 1);
    expect(await answersIn(t)).toEqual(["new"]);
  }, 240_000);

  realProcessIt("another person's message that waited does not take up the conversation the fallen start acted in", async () => {
    const t = await task();
    await t.write(VIOLET, await t.person());
    await t.recover("exit");
    await writeFile(t.mode, "ok");
    await t.passes();
    await answered(t, 1);
    expect(await answersIn(t)).toEqual(["new"]);
  }, 240_000);

  /** A person's Stop that reaches this run in the moment in which it falls. */
  const stopAsItFalls = async (t: Pick<Task, "db">, runId: string, userId: string) => void await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
    || ${JSON.stringify({ personStop: { requestedAt: new Date().toISOString(), userId } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
  /** The server's own start falls, with this person's Stop on it. The provider works again from the next start on. */
  async function stoppedFall(t: Task, stopper: string) {
    t.edits.beforeResume = async execution => {
      if ((await t.runs()).findIndex(run => run.id === execution.binding.runId) === 2) await stopAsItFalls(t, execution.binding.runId, stopper);
      else await writeFile(t.mode, "ok");
    };
    await t.recover("exit");
    t.edits.beforeResume = undefined;
    await writeFile(t.mode, "ok");
  }
  /** What these persons find in the Inbox about the task, read as its page reads it. */
  async function inbox(t: Task, ...people: string[]) {
    const feeds = await Promise.all([t.owner, ...people].map(userId => attentionService(t.db).list(t.companyId, { userId, view: "all" })));
    return feeds.flatMap(feed => feed.items).filter(item => item.subject.id === t.issueId || item.subject.metadata?.sourceIssueId === t.issueId).map(item => item.sourceKind);
  }
  /** The task as it is after that time: everything of it lies further back, and the server has made its regular passes, also those that look for a task on which nobody works. */
  async function minutesLater(t: Task, minutes = 25) {
    for (let passed = 0; passed < minutes; passed += 5) {
      for (const table of ["issues", "issue_comments", "issue_thread_interactions", "heartbeat_runs", "heartbeat_run_events", "native_run_finalizations", "issue_recovery_actions", "agent_wakeup_requests"]) {
        const columns = [...await t.db.execute<{ column_name: string }>(sql`select column_name from information_schema.columns
          where table_schema = 'public' and table_name = ${table} and data_type = 'timestamp with time zone' and is_generated = 'NEVER'`)];
        await t.db.execute(sql`update ${sql.identifier(table)} set ${sql.join(columns.map(({ column_name: name }) => sql`${sql.identifier(name)} = ${sql.identifier(name)} - interval '5 minutes'`), sql`, `)}
          where company_id = ${t.companyId}`);
      }
      await t.db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} - 'freshContinuationCheck'` }).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
      await t.passes(true, 1);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
      await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.drain();
    }
  }
  const openHolds = async (t: Task) => (await t.holds()).filter(hold => hold.status === "active").map(hold => [hold.cause, hold.ownerType]);

  // The Stop ends nothing that others wait for, and the fall is told by its own name. So the answer finds the conversation, and its end closes the hold.
  realProcessIt.each((["answer to a card", "message"] as const).flatMap(what => (["finishes the task", "leaves the task open"] as const).map(turn => [what, turn] as const)))(
    "somebody else stops the server's start as it falls: the %s that waited goes on in the saved conversation, once, and nothing stays in the Inbox when the turn %s", async (what, turn) => {
    const t = await task(), second = await t.person();
    if (what === "message") await t.write(ORANGE); else await t.answerCard(ORANGE);
    t.edits.everyTurnLeavesOpen = turn === "leaves the task open";
    await stoppedFall(t, second);
    await t.passes(true, 5);
    const after = async () => ({ answers: await answersIn(t), heard: (await t.heard()).orange.filter(Boolean).length, waiting: (await t.waiting()).length, holds: await openHolds(t),
      inbox: (await inbox(t, second)).filter(kind => kind === "recovery_action"), status: await t.status() });
    const settled = { answers: ["saved"], heard: 1, waiting: 0, holds: [], inbox: [], status: turn === "finishes the task" ? "done" : "in_review" };
    expect(await after()).toEqual(settled);
    expect((await t.runs()).at(-1)!.responsibleUserId, "in the name of the person who gave it").toBe(t.owner);
    await minutesLater(t);
    expect(await after(), "25 minutes later").toEqual(settled);
  }, 300_000);

  realProcessIt("somebody else stops the server's start as it falls, and files of that run are not saved: that hold stays when the message is answered", async () => {
    const t = await task(), second = await t.person();
    await t.write(VIOLET);
    await stoppedFall(t, second);
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", cause: "native_workspace_finalization_owner_unverified",
      fingerprint: "files", ownerType: "board", returnOwnerAgentId: t.agentId, nextAction: "Check the files.", evidence: { runId: (await t.runs())[2]!.id } });
    await t.passes(true, 5);
    await answered(t, 1);
    expect(await openHolds(t)).toEqual([["native_workspace_finalization_owner_unverified", "board"]]);
  }, 240_000);

  realProcessIt.each(["writes", "sets the task to done"] as const)("somebody else stops the server's start as it falls, nobody waits, and then a person %s: nothing stays in the Inbox", async then => {
    const t = await task(), second = await t.person();
    await stoppedFall(t, second);
    await minutesLater(t);
    expect((await t.runs()).map(run => run.status), "nothing starts by itself").toEqual(["succeeded", "failed", "failed"]);
    if (then === "writes") {
      await t.write(VIOLET);
      await t.passes();
      await answered(t, 1);
      expect(sum((await t.heard()).violet)).toBe(1);
      expect(await answersIn(t)).toEqual(["saved"]);
    } else {
      await issueService(t.db).update(t.issueId, { actorUserId: t.owner, status: "done" });
      // The regular pass over finished tasks.
      await minutesLater(t, 5);
      expect(await t.runs()).toHaveLength(3);
    }
    expect([await openHolds(t), await inbox(t, second)]).toEqual([[], []]);
    await minutesLater(t);
    expect([await openHolds(t), await inbox(t, second)], "25 minutes later").toEqual([[], []]);
  }, 400_000);

  realProcessIt("the person who answered stops the server's start as it falls: the answer stays saved and nothing starts, and with their next message the agent has both and the Inbox is empty", async () => {
    const t = await task();
    await t.answerCard(ORANGE);
    await stoppedFall(t, t.owner);
    await t.passes(true, 5);
    await minutesLater(t);
    expect([(await t.runs()).length, sum((await t.heard()).orange), (await t.waiting()).length]).toEqual([3, 0, 1]);
    await t.write(VIOLET);
    await t.passes(true, 3);
    expect(await t.waiting()).toEqual([]);
    const { violet, orange } = await t.heard();
    expect([violet.filter(Boolean).length > 0, orange.filter(Boolean).length > 0]).toEqual([true, true]);
    const later = (await t.runs()).slice(3);
    expect(later.filter(run => run.contextSnapshot?.interactionId).length, "one turn at most is started for the answer").toBeLessThanOrEqual(1);
    expect((await t.took()).flat(), "and one for the message").toEqual([1]);
    expect(await answersIn(t)).toEqual(later.map(() => "saved"));
    expect([await openHolds(t), await inbox(t)]).toEqual([[], []]);
  }, 400_000);

  // The server does not go on from this crash by itself: the task stays where the Stop left it, until a person writes.
  realProcessIt.each((["nothing", "the owner's message"] as const).flatMap(carried => (["the owner", "somebody else"] as const).map(stopper => [carried, stopper] as const)))(
    "the first start falls with a Stop on it (it carried %s, pressed by %s): nothing starts by itself, and the next message goes on in the saved conversation and leaves nothing in the Inbox", async (carried, stopper) => {
    let second = "";
    const t: Task = await task("exit", carried === "nothing" ? undefined : "opening", async (opening, runId) => {
      second = await personIn(opening);
      await stopAsItFalls(opening, runId, stopper === "the owner" ? opening.owner : second);
    });
    await writeFile(t.mode, "ok");
    await t.passes(true, 5);
    await minutesLater(t);
    expect([(await t.runs()).map(run => run.status), sum((await t.heard()).violet), await t.status()]).toEqual([["succeeded", "failed"], 0, "blocked"]);
    expect((await openHolds(t)).map(([, owner]) => owner), "a person decides").toEqual(["board"]);
    await t.write(ORANGE);
    await t.passes();
    await answered(t, carried === "nothing" ? 1 : 2);
    expect(await answersIn(t)).toEqual(["saved"]);
    // The run that takes the carried message along names no run before it. The regular pass over finished tasks ends the hold then.
    if (carried !== "nothing") await minutesLater(t, 5);
    expect([await openHolds(t), await inbox(t, second)]).toEqual([[], []]);
  }, 400_000);

  // The model may have read what that start brought. Its hold keeps the name of the Stop, and the board decides.
  realProcessIt.each(["the turn is out when it falls", "the turn was committed to go out, and nothing of it is written"] as const)("somebody else stops the server's start, and %s: nothing goes out again, and the hold stays", async how => {
    const t = await task("exit", "opening"), second = await t.person();
    if (how === "the turn is out when it falls") {
      const turns = async () => (await readFile(t.turns, "utf8")).trim().split("\n").length, before = await turns();
      const falls = t.recover("exit-turn-late").catch(error => { if (!/did not durably suspend|command_journal_full/.test(String(error))) throw error; });
      await expect.poll(turns, { timeout: 60_000 }).toBe(before + 1);
      await stopAsItFalls(t, (await t.runs())[2]!.id, second);
      await writeFile(t.mode, "exit-turn");
      await falls;
    } else {
      t.edits.beforeResume = async ({ binding: { runId } }) => {
        await t.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"firstTurnDispatchCommitted":true}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
        await stopAsItFalls(t, runId, second);
      };
      await t.recover("exit");
      t.edits.beforeResume = undefined;
    }
    await writeFile(t.mode, "ok");
    await t.passes();
    await minutesLater(t);
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "failed"]);
    expect(sum((await t.heard()).violet), "what the turn had taken").toBe(how === "the turn is out when it falls" ? 1 : 0);
    expect(await openHolds(t)).toEqual([["native_session_interrupted", "board"]]);
    expect(await inbox(t, second)).toEqual(["recovery_action", "recovery_action"]);
  }, 400_000);

  /** The card is answered, stopped and written after as the page does it: each press is its own route. */
  async function askedCard(t: Task) {
    const id = randomUUID();
    await t.db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, sourceRunId: t.first.id, createdByAgentId: t.agentId, kind: "ask_user_questions",
      status: "pending", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "which", prompt: "Which one first?", selectionMode: "single",
        options: [{ id: "it", label: ORANGE }, { id: "none", label: "None" }] }] } });
    const post = async (person: string, path: string, body: object, status: number) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "board", source: "session", userId: person, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }; next(); });
      app.use("/api", issueRoutes(t.db as never, {} as never, {}));
      const response = await request(app).post(`/api/issues/${t.issueId}/${path}`).send(body);
      expect(response.status, JSON.stringify(response.body)).toBe(status);
      return response.body as { id: string };
    };
    return { delivery: () => t.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, id)), answer: (person: string) => post(person, `interactions/${id}/respond`, { answers: [{ questionId: "which", optionIds: ["it"] }] }, 200),
      async say(person: string, body: string) {
        const comment = await post(person, "comments", { body, clientRequestId: randomUUID() }, 201);
        await expect.poll(async () => (await t.wakes()).some(wake => JSON.stringify(wake.payload).includes(comment.id)), { timeout: 15_000 }).toBe(true);
        return comment.id;
      } };
  }

  /** The server's own start falls while this person's Stop, pressed on the page, is on its way to it. */
  async function stoppedOnThePage(t: Task, stopper: string) {
    let pressed: Promise<void> | undefined;
    t.edits.beforeResume = async ({ binding: { runId } }) => {
      if (pressed) return;
      pressed = pressStop(t, runId, stopper);
      await expect.poll(async () => (await t.runs()).find(run => run.id === runId)?.resultJson, { timeout: 20_000 })
        .toSatisfy((result: any) => Boolean(result?.personStop || result?.startupCancellation));
    };
    await t.recover("exit");
    await pressed;
    t.edits.beforeResume = undefined;
    await writeFile(t.mode, "ok");
  }

  realProcessIt.each(["somebody else", "the person who answered", "somebody else, before the conversation is noted under that start,"] as const)("a card is answered on the page, and %s presses Stop there as the server's start falls: the answer waits, and goes with its person's next message, once, in the saved conversation", async who => {
    const t = await task(), second = await t.person(), card = await askedCard(t), stopper = who === "the person who answered" ? t.owner : second;
    await card.answer(t.owner);
    await stoppedOnThePage(t, stopper);
    // About one press in ten ends the run before its server gets to that. Its row is then as the run before left it.
    if (who.includes("before")) await t.db.update(agentTaskSessions).set({ lastRunId: t.crashed.id }).where(and(eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.taskKey, t.issueId)));
    await t.passes(true, 3);
    await minutesLater(t);
    expect([(await t.runs()).length, sum((await t.heard()).orange)], "nobody else starts it").toEqual([3, 0]);
    expect(await card.delivery()).toMatchObject([{ status: "held", answeringUserId: t.owner }]);
    await card.say(t.owner, VIOLET);
    await t.passes(true, 3);
    const runs = (await t.runs()).slice(3);
    expect(runs.map(run => [run.status, run.responsibleUserId === t.owner]), "one turn, in the name of the person who gave it").toEqual([["succeeded", true]]);
    expect(await card.delivery(), "the card's delivery names that turn").toMatchObject([{ status: "delivered", targetRunId: runs[0]!.id }]);
    const { violet, orange } = await t.heard();
    expect([violet.filter(Boolean).length, orange.filter(Boolean).length]).toEqual([1, 1]);
    expect(await answersIn(t)).toEqual(["saved"]);
    expect([await openHolds(t), await inbox(t, second)]).toEqual([[], []]);
    await minutesLater(t);
    expect([(await t.runs()).length, await openHolds(t), await inbox(t, second)], "25 minutes later").toEqual([4, [], []]);
  }, 400_000);

  realProcessIt("a card is answered on the page, somebody else stops the server's start as it falls and writes first: their turn is not given the answer, and it still goes with its own person's next message, once", async () => {
    const t = await task(), second = await t.person(), card = await askedCard(t);
    await card.answer(t.owner);
    await stoppedOnThePage(t, second);
    await card.say(second, "Check the green ledger");
    await t.passes(true, 3);
    expect([sum((await t.heard()).orange), (await t.runs()).at(-1)]).toMatchObject([0, { status: "succeeded", responsibleUserId: second }]);
    expect((await t.runs()).at(-1)!.nativeSessionId, "nor the conversation that worked for the other person").not.toBe(t.first.nativeSessionId);
    expect(await card.delivery()).toMatchObject([{ status: "held", answeringUserId: t.owner }]);
    const before = (await t.runs()).length;
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await card.say(t.owner, VIOLET);
    await t.passes(true, 3);
    const own = (await t.runs()).slice(before);
    expect(own.map(run => [run.status, run.responsibleUserId === t.owner])).toEqual([["succeeded", true]]);
    expect(await card.delivery()).toMatchObject([{ status: "delivered", targetRunId: own[0]!.id }]);
    expect((await t.heard()).orange.filter(Boolean)).toHaveLength(1);
  }, 400_000);
});
