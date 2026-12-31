// Fork: two kinds of starts end before their turn, and each keeps a person's Stop in its own way. A start that failed in setup carries a
// mark that ends its next try (person-stop-before-turn.ts). A run that fell while its saved conversation opened gives up the start that the
// server owes after the crash (crash-start-stopped.fork.ts). The Stop route asks both, one after the other. Here each does its own job, and
// neither lets a turn follow or takes the person's Retry away because of the other one's mark. Real queue, PostgreSQL, executor, Runner and
// routes. Only the model is a stand-in. The cases also hold when servers share the work: PAPERCLIP_CROSS_PROCESS_WORK=true.
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { heartbeatRuns, issueComments, issueRecoveryActions, issues, issueThreadInteractions, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { heartbeatService } from "../heartbeat.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../question-response-delivery.js";
import { RepositoryCatalogUnavailableError } from "../repository-catalog-unavailable-error.js";

describeEmbeddedPostgres("a person's Stop on a start that failed in setup, and on a run that fell while its conversation opened", () => {
  const crash = piCrashFixture();
  /** The task's second run has fallen while it opened the saved conversation. The provider works again. */
  async function fallen() {
    const t = await crash("exit");
    await writeFile(t.mode, "ok");
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "board", userId: t.owner, companyIds: [t.companyId], source: "local_implicit" }; next(); });
    app.use("/api", agentRoutes(t.db as never, {} as never), issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), t.companyId)))));
    app.use(errorHandler);
    const newest = async () => (await t.runs()).at(-1)!;
    const turns = async () => (await t.inputs()).length;
    /** Everything that brings the next start by itself: the start owed after a crash, a due retry, a saved message and the queue. */
    const passes = async () => {
      for (let pass = 0; pass < 3; pass++) {
        await settleUnrecoverableExecutions(t.db, new Date());
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
        await t.heartbeat.resumeDeferredExecutionReceipts({});
        await t.drain();
      }
    };
    // The same server while its setup fails, in a way that it tries again by itself. The environment refuses before anything else happens.
    const local = environmentRuntimeService(t.db).getDriver("local")!;
    let unavailable = false;
    const refusing = heartbeatService(t.db, { runStartHandover: { isYielding: () => false, refreshIfStale: () => null },
      environmentRuntime: environmentRuntimeService(t.db, { drivers: [{ ...local, async acquireRunLease() {
        if (unavailable) throw new JsonRpcCallError({ code: -32000, message: "Sandbox creation failed (HTTP 502)",
          data: { schema: "paperclip/environment-acquire-error/v1", providerDiagnostic: { httpStatus: 502 } } });
        throw new RepositoryCatalogUnavailableError();
      } }] }) });
    return { ...t, newest, turns, passes,
      /** The start that `asking` brings fails in setup. */
      async page() { return (await request(app).get(`/api/issues/${t.issueId}`).expect(200)).body; },
      async failsInSetup(asking: () => Promise<unknown>, outage = false) {
        unavailable = outage;
        t.edits.holdClaim = true;
        await asking();
        await refusing.resumeQueuedRuns();
        await refusing.drainActiveRunExecutions();
        t.edits.holdClaim = false;
      },
      async write(body: string) {
        await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
        const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body }).returning();
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner,
          payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
          contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      },
      /** The person answers a card of the agent, and this server delivers the answer. */
      async answer(card: string, answers: { questionId: string; optionIds: string[] }[]) {
        const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
        await issueThreadInteractionService(t.db).answerQuestions(issue!, card, { answers }, { userId: t.owner });
        await questionResponseDeliveryService(t.db, { heartbeat: t.heartbeat }).deliver(card);
      },
      async press(runId: string) { await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200); },
      async retry() {
        const before = await turns();
        await request(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: (await newest()).id, idempotencyKey: randomUUID() }).expect(202);
        await t.drain();
        await passes();
        return await turns() - before;
      } };
  }
  type Task = Awaited<ReturnType<typeof fallen>>;
  const mark = (run: { resultJson: unknown }) => (run.resultJson as { personStop?: { userId?: string; beforeTurn?: boolean } } | null)?.personStop;
  const crashHolds = async (t: Task) => (await t.holds()).filter(hold => hold.cause === "native_provider_process_crashed").map(hold => [hold.status, hold.outcome]);
  /** No turn follows by itself, nothing is left that would start one, and the person's Retry starts exactly one. */
  async function waitsForPerson(t: Task) {
    const before = await t.turns();
    await t.passes();
    expect(await t.turns() - before, "a turn after the Stop").toBe(0);
    expect((await t.runs()).filter(run => ["queued", "running", "scheduled_retry"].includes(run.status))).toEqual([]);
    expect(await t.retry(), "turns after Retry").toBe(1);
    expect((await t.newest()).status).toBe("succeeded");
  }
  /** A message's start fails in setup, behind a crash that is long over. */
  async function failedInSetup() {
    const t = await fallen();
    await t.passes();
    expect((await t.newest()).status, "the server went on after the crash").toBe("succeeded");
    await t.failsInSetup(() => t.write("Check April too."));
    const [failed, next] = (await t.runs()).slice(-2);
    expect([failed!.status, failed!.errorCode, next!.status]).toEqual(["failed", "repository_catalog_unavailable", "scheduled_retry"]);
    return { t, failed: failed! };
  }

  realProcessIt("a start that failed in setup: the Stop ends its next try and leaves the crash before it alone", async () => {
    const { t, failed } = await failedInSetup(), holds = await crashHolds(t);
    await t.press(failed.id);
    const runs = await t.runs();
    expect(mark(runs.at(-2)!)).toMatchObject({ userId: t.owner, beforeTurn: true });
    expect(runs.at(-1)!.status).toBe("cancelled");
    expect(mark(runs[1]!), "the run that had fallen").toBeUndefined();
    expect(await crashHolds(t)).toEqual(holds);
    await waitsForPerson(t);
  }, 240_000);

  realProcessIt("a run that fell while its conversation opened: the Stop ends the start that the server owes, and it is no failed setup", async () => {
    const t = await fallen();
    await t.press(t.crashed.id);
    expect(mark((await t.runs())[1]!)).toMatchObject({ userId: t.owner });
    expect(mark((await t.runs())[1]!)).not.toHaveProperty("beforeTurn");
    expect(await crashHolds(t)).toEqual([["resolved", "cancelled"]]);
    await waitsForPerson(t);
  }, 240_000);

  realProcessIt.each(["the start that failed", "the next try"])("the server's own start after a fall fails in setup: a Stop that names %s ends it all", async named => {
    const t = await fallen();
    await t.failsInSetup(() => t.recover("ok"));
    const [, crashed, failed, next] = await t.runs();
    expect([failed!.status, failed!.errorCode, next!.status]).toEqual(["failed", "repository_catalog_unavailable", "scheduled_retry"]);
    await t.press(named === "the next try" ? next!.id : failed!.id);
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "failed", "cancelled"]);
    expect(mark((await t.runs())[1]!), `the run that had fallen, ${crashed!.id}`).toBeUndefined();
    await waitsForPerson(t);
  }, 240_000);

  realProcessIt("after a stopped setup the next message's run falls while the conversation opens: a second Stop holds as the first one did", async () => {
    const { t, failed } = await failedInSetup();
    await t.press(failed.id);
    await writeFile(t.mode, "exit");
    const before = (await t.runs()).length;
    await t.write("Then go on.");
    await t.drain();
    const fell = (await t.runs())[before]!;
    expect(fell).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    await writeFile(t.mode, "ok");
    await t.press(fell.id);
    expect(mark((await t.runs())[before]!)).not.toHaveProperty("beforeTurn");
    await waitsForPerson(t);
  }, 240_000);

  realProcessIt.each(["while the start is preparing", "once the next try is booked"])("an answer that a Stop holds comes once, with its author's next message: Stop %s", async moment => {
    const t = await fallen(), id = randomUUID(), answered = "Which word?: The violet one";
    await t.passes();
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    await t.db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions", status: "pending",
      continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, payload: { version: 1, questions: [{ id: "q", prompt: "Which word?",
        selectionMode: "single", options: [{ id: "a", label: "The violet one" }] }] } });
    const answer = () => t.answer(id, [{ questionId: "q", optionIds: ["a"] }]);
    if (moment === "once the next try is booked") {
      await t.failsInSetup(answer);
      const [failed, next] = (await t.runs()).slice(-2);
      expect([failed!.status, next!.status]).toEqual(["failed", "scheduled_retry"]);
      await t.press(failed!.id);
    } else {
      let pressed: Promise<void> | undefined;
      t.edits.beforeDispatch = async () => { t.edits.beforeDispatch = undefined; await (pressed = t.press((await t.newest()).id)); };
      await answer();
      await t.drain();
      await pressed;
    }
    const before = await t.turns();
    await t.passes();
    expect((await t.newest()).status).toBe("cancelled");
    expect(await t.turns() - before, "a turn after the Stop").toBe(0);
    for (const body of ["Then go on.", "And check May."]) { await t.write(body); await t.drain(); await t.passes(); }
    const inputs = (await t.inputs()).slice(before);
    expect(inputs.map(input => input.includes("And check May."))).toEqual([false, true]);
    expect(inputs.map(input => input.split(answered).length - 1), "how often each turn brings the answer").toEqual([1, 0]);
  }, 240_000);

  realProcessIt.each(["failed start", "booked try", "neither"])("a renewed message: Stop names %s", async target => {
    const t = await fallen();
    await t.passes();
    const { db, companyId, agentId, issueId } = t, runId = randomUUID(), now = new Date();
    // A prior cancellation with a hold. A new message releases it; the scheduler must renew that
    // message's authorization, but the renewal is not another request from the person.
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", nativePhase: "observed", status: "cancelled", errorCode: "cancelled", startedAt: now, finishedAt: now,
      contextSnapshot: { issueId, taskId: issueId }, resultJson: { startupPreparationSettledAt: now.toISOString() } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed" });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${runId}`, ownerType: "system",
      returnOwnerAgentId: agentId, status: "active", evidence: { runId }, nextAction: "Verify the previous execution." });
    const before = await t.turns(), body = "Check September too.";
    await t.failsInSetup(() => t.write(body), true);
    const [failed, next] = (await t.runs()).slice(-2);
    expect([failed?.status, failed?.errorCode, next?.status]).toEqual(["failed", "environment_provider_unavailable", "scheduled_retry"]);
    expect(failed!.contextSnapshot?.explicitUserContinuation).toMatchObject({ previousRunId: runId });
    expect(next!.contextSnapshot?.explicitUserContinuation).toMatchObject({ previousRunId: failed!.id });
    if (target !== "neither") await t.press(target === "failed start" ? failed!.id : next!.id);
    await t.passes();
    const inputs = (await t.inputs()).slice(before);
    expect(inputs.map(input => input.includes(body)), "turns carrying the message").toEqual(target === "neither" ? [true] : []);
    if (target === "neither") return;
    expect(await t.page()).toMatchObject({ status: "in_progress", interruption: { state: "waiting_for_user",
      canRetry: true, stoppedContinuation: { userId: t.owner } } });
    expect(await t.retry()).toBe(1);
  }, 240_000);

  realProcessIt("without a Stop the server goes on by itself after both", async () => {
    const t = await fallen(), before = await t.turns();
    await t.failsInSetup(() => t.recover("ok"));
    await t.passes();
    expect(await t.turns() - before).toBe(1);
    expect((await t.newest()).status).toBe("succeeded");
  }, 240_000);
});
