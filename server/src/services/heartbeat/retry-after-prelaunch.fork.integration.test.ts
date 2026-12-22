// Fork: recovery may keep a verified checkpoint, never change the requester.
// Real PostgreSQL, authenticated HTTP, heartbeat, Runner and session publication.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect } from "vitest";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boardAuthService } from "../board-auth.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { issueService } from "../issues.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";

describeEmbeddedPostgres("restart recovery of a task with a kept native conversation", () => {
  const box = useRestartRecovery();
  const {
    drain, opens, runs, wakeWhere, taskWakes, openBoard, occupySlot,
    settlePrelaunchFailure, lostUpload,
  } = box;

  realProcessIt.each([...box.common, ...box.taskControls].map(cause => ({ route: "task", cause })))(
    "the $route continuation after $cause respects the current conversation", box.checkContinuation, 60_000);

  realProcessIt.each(["task", "detail"].flatMap(route => ["pinned", "pin missing", "receipt changed", "A note", "B note"].map(mode => ({ route, mode }))))(
    "a $route Retry interrupted at handover before selection: $mode", async ({ route, mode }) => {
    const { db, companyId, agentId, owner, commenter, heartbeat } = box.current();
    const { issueId, runId, prior } = await lostUpload(owner, 1, true);
    const body = "Read the elm ledger.";
    if (mode.endsWith("note")) await issueService(db).addComment(issueId, body,
      { userId: mode === "A note" ? owner : commenter }, { authorType: "user" });
    const browser = await openBoard(owner, true);
    const release = await occupySlot();
    if (route === "task") await browser.post(`/api/issues/${issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
    else await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
    const retry = (await runs(issueId)).at(-1)!;
    expect(retry).toMatchObject({ status: "queued", nativeSessionId: null, contextSnapshot: { forceFreshSession: true } });
    // Lose the claim before any session selection. No working provider was started.
    const stamp = new Date();
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: issueId,
      nativePhase: "terminal_failure", startedAt: stamp, finishedAt: stamp,
      errorCode: "native_warm_owner_handover_timeout", error: "native_warm_owner_handover_timeout",
      ...(mode === "pin missing" ? { runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'personRetryCheckpoint'` } : {}),
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, retry.id)));
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: stamp,
      ...(mode === "receipt changed" ? { requestedByActorId: commenter } : {}),
    }).where(wakeWhere(retry.wakeupRequestId!));
    await db.insert(nativeRunFinalizations).values({ runId: retry.id, companyId, issueId, phase: "terminal_failure",
      failureCode: "native_warm_owner_handover_timeout", recoveryState: "blocked" });
    await settlePrelaunchFailure(issueId, retry.id);
    expect(await ensureFreshContinuation(db, { companyId, runId: retry.id, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await release();
    await drain();
    const history = await runs(issueId);
    expect(history).toHaveLength(4);
    const next = history.at(-1)!;
    expect(next.status).toBe("succeeded");
    if (mode.endsWith("note")) {
      const sent = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position(${body} in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(sent).toEqual([{ run: next.id }]);
    }
    const kept = mode === "pinned" || mode === "A note";
    expect.soft(next.nativeSessionId === prior.nativeSessionId).toBe(kept);
    expect((await opens()).slice(1)).toEqual([`${kept ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["task", "detail"].flatMap(route => ["B then A", "A only", "B after claim", "B answer"].map(order => ({ route, order }))))(
    "a queued manual $route Retry checks the authors on its shared account: $order", async ({ route, order }) => {
    const { db, companyId, agentId, owner, commenter, grantId, heartbeat } = box.current();
    const { issueId, runId, prior } = await lostUpload(owner, 1, true);
    const browser = await openBoard(owner, true);
    const release = await occupySlot();
    if (route === "task") await browser.post(`/api/issues/${issueId}/retry`)
      .send({ idempotencyKey: randomUUID(), observedRunId: runId }).expect(202);
    else await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "retry_failed_run", failedRunId: runId, payload: { issueId }, idempotencyKey: randomUUID() }).expect(202);
    const queued = (await runs(issueId)).at(-1)!;
    expect(queued.status).toBe("queued");
    expect(queued.runnerProfileJson?.personRetryCheckpoint).toMatchObject({ writerId: prior.id });
    const text = "Check the cedar ledger.";
    if (order === "B after claim") {
      box.afterClaim = async id => {
        if (id === queued.id) await issueService(db).addComment(issueId, text, { userId: commenter }, { authorType: "user" });
      };
    } else if (order === "B answer") {
      const cards = (await import("../issue-thread-interactions.js")).issueThreadInteractionService(db);
      const issue = { companyId, id: issueId };
      const card = await cards.create(issue, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
        payload: { version: 1, questions: [{ id: "report", prompt: "Which month?", selectionMode: "single", required: true,
          options: [{ id: "may", label: "May" }, { id: "june", label: "June" }] }] } }, { agentId });
      await cards.answerQuestions(issue, card.id, { answers: [{ questionId: "report", optionIds: ["may"] }] }, { userId: commenter });
    } else {
      const send = async (client: typeof browser, body: string) => {
        const message = await client.post(`/api/issues/${issueId}/comments`).send({ body }).expect(201);
        await waitForCondition("comment joined the manual Retry", async () => (await taskWakes(issueId))
          .some(w => w.payload?.commentId === message.body.id && w.runId === queued.id));
      };
      if (order === "B then A") {
        const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: commenter, name: "Comment" });
        await send(request.agent(box.api!).set("Origin", "http://127.0.0.1:3100").set("Authorization", `Bearer ${token}`), text);
      }
      await send(browser, order === "A only" ? text : "Check the pine ledger too.");
      await heartbeat.drainActiveRunExecutions();
    }
    await release();
    await drain();
    const next = (await runs(issueId)).at(-1)!;
    expect(next).toMatchObject({ id: queued.id, status: "succeeded", responsibleUserId: owner,
      contextSnapshot: { aiConnection: { grantId } } });
    if (order !== "B answer") {
      const submissions = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(submissions).toEqual([{ run: queued.id }]);
    }
    const keep = order === "A only";
    expect(next.nativeSessionId === prior.nativeSessionId).toBe(keep);
    expect((await opens()).slice(1)).toEqual([`${keep ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`]);
  }, 60_000);
});
