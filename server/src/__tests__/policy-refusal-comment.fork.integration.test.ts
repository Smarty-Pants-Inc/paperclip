// test-budget:allow-standalone-db: the native Pi fixture owns the Runner, controller and session database.
import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agentApiKeys, agents, agentWakeupRequests, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { boardAuthService } from "../services/board-auth.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { piCrashFixture } from "./helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("comments on a task held after a Pi policy refusal", () => {
  const task = piCrashFixture();

  async function heldTask(who: string) {
    const t = await task("policy");
    const { db, issueId, agentId, companyId, owner } = t;
    const issue = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const held = await issue();
    expect(held).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
    const person = who.startsWith("person"), patch = who.startsWith("PATCH");
    const sender = who.includes("peer") ? randomUUID() : agentId;
    const actorRun = randomUUID(), otherIssue = randomUUID();
    const key = person ? (await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: owner, name: "Person" })).token : randomUUID();
    if (!person) {
      if (sender !== agentId) await db.insert(agents).values({ id: sender, companyId, name: "Peer", role: "engineer", adapterType: "process", status: "idle" });
      await db.insert(agentApiKeys).values({ agentId: sender, companyId, responsibleUserId: owner,
        keyHash: createHash("sha256").update(key).digest("hex"), name: "Sender" });
      await db.insert(issues).values({ id: otherIssue, companyId, title: "Report", status: "in_progress", assigneeAgentId: sender, responsibleUserId: owner });
      await db.insert(heartbeatRuns).values({ id: actorRun, companyId, agentId: sender, issueId: otherIssue, invocationSource: "assignment",
        status: "running", startedAt: new Date(), responsibleUserId: owner, contextSnapshot: { issueId: otherIssue } });
    }
    const app = express();
    app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const url = `/api/issues/${issueId}`;
    const notes = () => db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    const wakes = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId)))
      .filter(w => w.payload?.issueId === issueId && w.reason !== "manual");
    return { t, issue, held, person, patch, sender, actorRun, key, app, url, notes, wakes };
  }

  realProcessIt.each(["confirmation", "question", "question then release"])(
    "admits the agent's interaction while ordinary comments are held: %s", async scenario => {
      const { t, issue, held, sender, actorRun, key, app, url, wakes } = await heldTask("peer");
      const { db, companyId, issueId, agentId } = t;
      const question = scenario !== "confirmation";
      const card = await issueThreadInteractionService(db).create({ id: issueId, companyId }, question ? {
        kind: "ask_user_questions", resolverPolicy: "anyone", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "scope", prompt: "Which report?",
          selectionMode: "single", required: true, options: [{ id: "current", label: "Current" }, { id: "all", label: "All" }] }] },
      } : { kind: "request_confirmation", continuationPolicy: "wake_assignee_on_accept", payload: { version: 1, prompt: "Use the current report?" } }, { agentId });
      expect(card.effectiveResolverPolicy).toBe("anyone");
      const status = question ? "answered" : "accepted";
      closeProcessRunAdmission();
      try {
        const result = await request(app).post(`${url}/interactions/${card.id}/${question ? "respond" : "accept"}`)
          .set("Authorization", `Bearer ${key}`).set("X-Paperclip-Run-Id", actorRun)
          .send(question ? { answers: [{ questionId: "scope", optionIds: ["current"] }] } : {}).expect(200);
        expect(result.body.status).toBe(status);
        await t.heartbeat.drainActiveRunExecutions();
        expect(await issue()).toMatchObject({ status: "blocked", lastStatusDecisionId: held.lastStatusDecisionId, statusVersion: held.statusVersion });
        const receipts = await wakes();
        expect.soft(receipts).toMatchObject([{ reason: "issue_commented", requestedByActorType: "agent", requestedByActorId: sender,
          payload: { mutation: "interaction", interactionId: card.id, interactionStatus: status }, runId: expect.any(String) }]);
        if (question) {
          const [delivery] = await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card.id));
          expect.soft(delivery?.lastErrorCode).not.toBe("question_response_wake_skipped");
          expect.soft(delivery).toMatchObject({ status: "fallback_queued", targetRunId: receipts[0]?.runId });
        }
        if (scenario === "question then release") {
          await issueService(db).update(issueId, { status: "in_progress", actorUserId: t.owner });
        }
      } finally { resetProcessRunAdmissionForTests(); }
      const runs = await t.drain();
      expect(runs).toHaveLength(3);
      expect(runs[2]).toMatchObject({ wakeupRequestId: (await wakes())[0]?.id, contextSnapshot: { interactionId: card.id } });
      if (scenario === "question") {
        // Dispatch still requires an answer to own the block; this question did not.
        expect(runs[2]).toMatchObject({ status: "cancelled", errorCode: "issue_not_in_progress" });
        expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      } else {
        expect(runs[2]?.status).toBe("succeeded");
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
      }
    }, 60_000);

  realProcessIt.each(["assignee", "peer", "assignee resume", "peer resume", "PATCH resume", "PATCH peer", "PATCH peer resume", "person", "person resume"])(
    "keeps the note and lets only the person resume: %s", async who => {
      const { t, issue, held, person, patch, sender, actorRun, key, app, url, notes, wakes } = await heldTask(who);
      const { db, owner, heartbeat } = t;
      // Observe durable admission first. The native fixture dispatches the queued run below.
      closeProcessRunAdmission();
      try {
        const call = (patch ? request(app).patch(url) : request(app).post(`${url}/comments`)).set("Authorization", `Bearer ${key}`);
        if (!person) call.set("X-Paperclip-Run-Id", actorRun);
        await call.send({ [patch ? "comment" : "body"]: "Updated report.", ...(who.includes("resume") ? { resume: true } : {}) }).expect(patch ? 200 : 201);
        const saved = (await notes()).filter(note => note.body === "Updated report.");
        expect(saved).toMatchObject([person ? { authorUserId: owner } : { authorAgentId: sender, createdByRunId: actorRun }]);
        if (person) await waitForCondition("person's message admitted", async () => (await wakes()).length > 0);
        await heartbeat.drainActiveRunExecutions();
        if (!person) {
          expect.soft(await issue()).toMatchObject({ status: "blocked", unblockDescriptor: held.unblockDescriptor,
            lastStatusDecisionId: held.lastStatusDecisionId, statusVersion: held.statusVersion });
          await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, actorRun));
        }
      } finally { resetProcessRunAdmissionForTests(); }
      const runs = (await t.drain()).filter(r => r.id !== actorRun);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume, ...(person ? [t.resume] : [])]);
      expect(runs).toHaveLength(person ? 3 : 2);
      if (person) {
        expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.crashed.nativeSessionId });
        expect(await wakes()).toMatchObject([{ reason: "issue_reopened_via_comment", requestedByActorType: "user" }]);
      } else expect(await wakes()).toEqual([]);
    }, 60_000);

  realProcessIt.each(["issue_commented", "issue_reopened_via_comment", "issue_comment_mentioned", "deferred context"])(
    "rechecks a late %s and preserves ordinary admission after the board releases the task", async reason => {
      const t = await task("policy");
      const { db, issueId, agentId, companyId, heartbeat } = t;
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, body: "A saved note." }).returning();
      const deferred = reason === "deferred context";
      const wake = () => heartbeat.wakeup(agentId, { reason: deferred ? "issue_execution_deferred" : reason, source: "automation", triggerDetail: "system",
        requestedByActorType: "agent", requestedByActorId: agentId, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: deferred ? "issue_commented" : reason, wakeCommentId: comment!.id } });
      await wake();
      expect(await t.drain()).toHaveLength(2);
      expect(await t.status()).toBe("blocked");
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      await issueService(db).update(issueId, { status: "todo", actorUserId: t.owner });
      await wake();
      const runs = await t.drain();
      // Mentions annotate only, even on a runnable task.
      if (reason === "issue_comment_mentioned") {
        expect(runs).toHaveLength(2);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      } else {
        expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.crashed.nativeSessionId });
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
      }
    }, 60_000);
});
