// test-budget:allow-standalone-db: the native Pi fixture owns the Runner, controller and session database.
import { createHash, randomUUID } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq, ne } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agentApiKeys, agents, agentWakeupRequests, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issues, issueThreadInteractions,
  statusDecisions } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { boardAuthService } from "../services/board-auth.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { advanceStoredTime } from "./helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { piCrashFixture } from "./helpers/pi-crash-continuation-hq.fork.js";

describeEmbeddedPostgres("comments on a task held after a Pi policy refusal", () => {
  const task = piCrashFixture();

  type Task = Awaited<ReturnType<typeof task>>;
  async function heldTask(who: string, refused?: Task) {
    const t = refused ?? await task("policy");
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

  const questions = { kind: "ask_user_questions" as const, resolverPolicy: "anyone" as const, continuationPolicy: "wake_assignee" as const,
    payload: { version: 1 as const, questions: [{ id: "scope", prompt: "Which report?", selectionMode: "single" as const, required: true,
      options: [{ id: "current", label: "Current" }, { id: "all", label: "All" }] }] } };
  const confirmation = { kind: "request_confirmation" as const, continuationPolicy: "wake_assignee_on_accept" as const,
    payload: { version: 1 as const, prompt: "Use the current report?" } };

  type Held = Awaited<ReturnType<typeof heldTask>>;
  /** The agent's card on the task, answered by whoever holds the key. */
  async function answerCard({ t, app, url }: Held, kind: "confirmation" | "question", key: string, actorRun?: string) {
    const question = kind === "question";
    const card = await issueThreadInteractionService(t.db).create({ id: t.issueId, companyId: t.companyId }, question ? questions : confirmation, { agentId: t.agentId });
    expect(card.effectiveResolverPolicy).toBe("anyone");
    const call = request(app).post(`${url}/interactions/${card.id}/${question ? "respond" : "accept"}`).set("Authorization", `Bearer ${key}`);
    if (actorRun) call.set("X-Paperclip-Run-Id", actorRun);
    const result = await call.send(question ? { answers: [{ questionId: "scope", optionIds: ["current"] }] } : {}).expect(200);
    expect(result.body.status).toBe(question ? "answered" : "accepted");
    return card.id;
  }

  /** The person writes on the task; everything this starts has ended when it returns. */
  async function personWrites({ t, app, url, wakes }: Held, body: string) {
    const { token } = await boardAuthService(t.db).createNamedBoardApiKey({ companyId: t.companyId, userId: t.owner, name: "Person" });
    closeProcessRunAdmission();
    try {
      await request(app).post(`${url}/comments`).set("Authorization", `Bearer ${token}`).send({ body }).expect(201);
      await waitForCondition("person's message admitted", async () => (await wakes()).some(wake => wake.requestedByActorType === "user" && wake.runId));
    } finally { resetProcessRunAdmissionForTests(); }
    return t.drain();
  }

  realProcessIt.each(["confirmation", "question"] as const)("keeps an agent's answer for the turn a person starts: %s", async kind => {
    const h = await heldTask("peer");
    const { t, issue, held, sender, actorRun, key, wakes } = h;
    closeProcessRunAdmission();
    let card: string;
    try {
      card = await answerCard(h, kind, key, actorRun);
      await t.heartbeat.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    await waitForCondition("answer saved", async () => (await wakes()).length > 0);
    expect(await t.drain()).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await issue()).toMatchObject({ status: "blocked", lastStatusDecisionId: held.lastStatusDecisionId, statusVersion: held.statusVersion });
    expect(await wakes()).toMatchObject([{ status: "deferred_issue_execution", requestedByActorType: "agent", requestedByActorId: sender,
      payload: { mutation: "interaction", interactionId: card }, runId: null }]);
    if (kind === "question") {
      const [delivery] = await t.db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card));
      expect(delivery?.lastErrorCode).not.toBe("question_response_wake_skipped");
    }
    const runs = await personWrites(h, "Go on.");
    expect(runs).toHaveLength(3);
    expect(runs[2]).toMatchObject({ status: "succeeded", contextSnapshot: { savedInteractionIds: [card] } });
    expect((await wakes()).find(wake => wake.payload?.interactionId === card)).toMatchObject({ status: "coalesced", runId: runs[2]!.id });
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
  }, 120_000);

  realProcessIt.each(["confirmation", "question"] as const)("goes on once when a person answers: %s", async kind => {
    const h = await heldTask("person");
    closeProcessRunAdmission();
    let card: string;
    try {
      card = await answerCard(h, kind, h.key);
      await waitForCondition("person's answer admitted", async () => (await h.wakes()).length > 0);
      await h.t.heartbeat.drainActiveRunExecutions();
    } finally { resetProcessRunAdmissionForTests(); }
    const runs = await h.t.drain();
    expect(runs).toHaveLength(3);
    expect(runs[2]).toMatchObject({ status: "succeeded", errorCode: null, contextSnapshot: { interactionId: card } });
    expect(await h.t.opens()).toEqual(["thread/start:-", h.t.resume, h.t.resume]);
    expect((await h.issue()).status).not.toBe("blocked");
  }, 120_000);

  const subtaskReport = (t: Pick<Task, "issueId">, summary: string) => ({ issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_children_completed",
    source: "native_status_decision", statusDecisionSource: "native_status_decision", nativeChildCompletionDecisionId: randomUUID(),
    childIssueSummaries: [{ id: randomUUID(), identifier: "SUB-1", title: "Count March", status: "done", summary }] });

  realProcessIt("holds a note and a subtask's result that came during the refused turn, and brings both to the person's turn", async () => {
    const peer = randomUUID();
    const t = await task("policy after work", undefined, async running => {
      const { db, heartbeat, companyId, agentId, issueId } = running;
      await db.insert(agents).values({ id: peer, companyId, name: "Peer", role: "engineer", adapterType: "process", status: "idle" });
      const [note] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: peer, body: "Check the violet ledger" }).returning();
      await heartbeat.wakeup(agentId, { reason: "issue_commented", source: "automation", triggerDetail: "system", requestedByActorType: "agent", requestedByActorId: peer,
        payload: { issueId, commentId: note!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: note!.id, source: "issue.comment" } });
      await heartbeat.wakeup(agentId, { reason: "issue_children_completed", source: "automation", triggerDetail: "system", allowRunCoalescing: false,
        requestedByActorType: "system", requestedByActorId: "a finished subtask", payload: { issueId },
        contextSnapshot: subtaskReport(running, "Check the orange ledger") });
    });
    expect((await rounds(t)).map(run => run.status)).toEqual(["succeeded", "failed"]);
    const h = await heldTask("peer", t);
    expect((await h.wakes()).map(wake => [wake.status, wake.runId])).toEqual([["deferred_issue_execution", null], ["deferred_issue_execution", null]]);
    await writeFile(t.mode, "ok");
    const runs = (await personWrites(h, "Go on.")).filter(run => run.id !== h.actorRun);
    expect(runs).toHaveLength(3);
    expect(runs[2]!.status).toBe("succeeded");
    expect((await h.wakes()).filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
    for (const heard of ["deliveries", "edited"]) {
      const turns = (await readFile(join(t.root, heard), "utf8")).trim().split("\n").map(Number);
      expect(turns.slice(0, 2), heard).toEqual([0, 0]);
      expect(turns[2], heard).toBeGreaterThan(0);
      expect(turns, heard).toHaveLength(3);
    }
  }, 120_000);

  realProcessIt.each([["a subtask's end", "issue_children_completed", "system"], ["a subtask that a person finished", "issue_children_completed", "user"],
    ["a finished blocker", "issue_blockers_resolved", "system"], ["a stuck subtask", "issue_blocker_stalled", "system"],
    ["a plugin", "plugin_issue_wakeup_requested", "system"]] as const)("is not started after the refusal by %s", async (_what, reason, actor) => {
    const t = await task("policy");
    const wake = () => t.heartbeat.wakeup(t.agentId, { reason, source: "automation", triggerDetail: "system", idempotencyKey: `late:${t.issueId}`,
      requestedByActorType: actor, requestedByActorId: actor === "user" ? t.owner : "a sweep", payload: { issueId: t.issueId },
      contextSnapshot: { ...subtaskReport(t, "Counted."), wakeReason: reason } });
    await wake();
    await wake();
    expect(await t.drain()).toHaveLength(2);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
    expect(await t.status()).toBe("blocked");
    const asked = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `late:${t.issueId}`));
    // The end of a blocker is settled at once: the task is held again for the person, and says so.
    if (reason === "issue_blockers_resolved") {
      expect(new Set(asked.map(wake => [wake.status, wake.runId, wake.reason].join()))).toEqual(new Set(["skipped,,issue_refused_text_stands"]));
    } else expect(asked).toMatchObject([{ status: "deferred_issue_execution", runId: null, reason }]);
  }, 60_000);

  realProcessIt("does not let the agent reopen the task", async () => {
    const { t, issue, held, actorRun, key, app, url } = await heldTask("assignee");
    const refused = await request(app).patch(url).set("Authorization", `Bearer ${key}`).set("X-Paperclip-Run-Id", actorRun).send({ status: "todo" }).expect(409);
    expect(refused.body.details).toMatchObject({ code: "refused_text_stands" });
    expect(await issue()).toMatchObject({ status: "blocked", statusVersion: held.statusVersion });
    expect((await t.drain()).filter(run => run.id !== actorRun)).toHaveLength(2);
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

  /** The rounds that start work by themselves: at once, again after twenty minutes, and on a server that has just started. */
  async function rounds(t: Task) {
    // The rounds go over every task: close what earlier cases left open, or this case's server would work on it.
    await t.db.update(issues).set({ status: "done" }).where(ne(issues.id, t.issueId));
    for (const minutes of [0, 21]) {
      if (minutes) await advanceStoredTime(t.db, minutes * 60_000);
      for (const server of [t.heartbeat, heartbeatService(t.db)]) {
        await settleUnrecoverableExecutions(t.db);
        await server.reapOrphanedRuns({ staleThresholdMs: 0 });
        await server.reconcileStrandedAssignedIssues();
        await t.drain();
      }
    }
    return t.runs();
  }

  realProcessIt("holds the task when the provider refuses after some work, until a person writes", async () => {
    const t = await task("policy after work", "opening");
    expect((await rounds(t)).map(run => run.status)).toEqual(["succeeded", "failed"]);
    const { held, issue, app, url, key, wakes } = await heldTask("person", t);
    expect(held.unblockDescriptor).toMatchObject({ action: expect.stringContaining("refused the task's text") });
    // The person's list leads with the reason; a second row of the same task joins that card.
    const cards = await t.cards();
    expect(cards.filter(card => card.id === card.obligationLeadId)).toMatchObject([{ whyNow: held.unblockDescriptor!.action }]);
    expect(new Set(cards.map(card => card.obligationKey)).size).toBe(1);
    const [note] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.agentId, body: "A note." }).returning();
    await t.heartbeat.wakeup(t.agentId, { reason: "issue_commented", source: "automation", triggerDetail: "system", requestedByActorType: "agent",
      requestedByActorId: t.agentId, payload: { issueId: t.issueId, commentId: note!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_commented", wakeCommentId: note!.id } });
    expect(await t.drain()).toHaveLength(2);
    expect(await issue()).toMatchObject({ status: "blocked", statusVersion: held.statusVersion });
    await writeFile(t.mode, "ok");
    const before = (await wakes()).length;
    closeProcessRunAdmission();
    try {
      await request(app).post(`${url}/comments`).set("Authorization", `Bearer ${key}`).send({ body: "Check the orange ledger" }).expect(201);
      await waitForCondition("person's message admitted", async () => (await wakes()).length > before);
    } finally { resetProcessRunAdmissionForTests(); }
    const runs = await t.drain();
    expect(runs).toHaveLength(3);
    expect(runs[2]).toMatchObject({ status: "succeeded", nativeSessionId: t.crashed.nativeSessionId });
    // The refused turn's own conversation goes on: it has the first message, and this turn brings the new one, once.
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect((await readFile(join(t.root, "edited"), "utf8")).trim().split("\n")).toEqual(["0", "0", "1"]);
  }, 120_000);

  realProcessIt.each(["flag after work", "untyped flag after work", "overload after work"] as const)("only non-refusals go on by themselves once: %s", async fault => {
    const t = await task(fault);
    const runs = await rounds(t);
    if (fault !== "overload after work") {
      expect(runs.map(run => run.status)).toEqual(["succeeded", "failed"]);
      expect(await t.status()).toBe("blocked");
      return;
    }
    expect(runs.map(run => run.status)).toEqual(["succeeded", "failed", "failed"]);
    expect(runs[2]!.contextSnapshot).toMatchObject({ nativeStatusRetry: { cause: "native_run_failed", sourceRunId: t.crashed.id } });
    expect(await t.status()).toBe("blocked");
  }, 120_000);

  realProcessIt.each([["refused", "Provider declined this request.", 0], ["flagged", "This content was flagged for possible cybersecurity risk.", 0],
    ["failed", null, 1], ["refused, asked again by a person and then lost", "Provider declined this request.", 1]] as const)("a review that was %s", async (end, message, asked) => {
    const t = await task("policy");
    const { db, companyId, agentId, issueId } = t;
    const reviewer = randomUUID(), card = randomUUID(), past = new Date(Date.now() - 20 * 60_000);
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, t.first.id));
    await db.insert(agents).values({ id: reviewer, companyId, name: "Reviewer", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "example/model" } });
    const [review] = await db.update(issues).set({ status: "in_review", unblockDescriptor: null, lastStatusDecisionId: decision!.id }).where(eq(issues.id, issueId)).returning();
    await db.update(statusDecisions).set({ decisionJson: { ...decision!.decisionJson, projectedStatusVersion: Number(review!.statusVersion) } }).where(eq(statusDecisions.id, decision!.id));
    await db.insert(issueThreadInteractions).values({ id: card, companyId, issueId, kind: "request_confirmation", sourceRunId: t.first.id, createdAt: past,
      addresseeAgentId: reviewer, createdByAgentId: agentId, effectiveResolverPolicy: "anyone", resolverPolicyProvenance: "explicit",
      payload: { version: 1, prompt: "Review the work.", target: { type: "custom", key: "native_completion_review", revisionId: decision!.id } } });
    await db.insert(heartbeatRuns).values({ companyId, agentId: reviewer, nativeIssueId: issueId, runtimeMode: "native", status: "failed", createdAt: past, finishedAt: past,
      contextSnapshot: { issueId, nativeReviewInteractionId: card, nativeReviewDecisionId: decision!.id },
      resultJson: message ? { providerFailure: { ...t.crashed.resultJson!.providerFailure as object, message } } : {} });
    if (end.includes("asked again")) await db.insert(heartbeatRuns).values({ companyId, agentId: reviewer, nativeIssueId: issueId, runtimeMode: "native", status: "failed",
      createdAt: new Date(past.getTime() + 60_000), finishedAt: new Date(past.getTime() + 60_000),
      contextSnapshot: { issueId, nativeReviewInteractionId: card, nativeReviewDecisionId: decision!.id }, resultJson: {} });
    await t.heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    // Take the wake away as it's counted: the next case's server would start it.
    expect(await db.delete(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, reviewer)).returning()).toHaveLength(asked);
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
      await writeFile(t.mode, "ok");
      const h = await heldTask("person", t);
      const released = await personWrites(h, "Please go on.");
      expect(released).toHaveLength(3);
      expect(released[2], JSON.stringify({ code: released[2]?.errorCode, reason: released[2]?.resultJson?.finalizationReasonCode,
        wake: released[2]?.contextSnapshot?.wakeReason })).toMatchObject({ status: "succeeded", nativeSessionId: t.crashed.nativeSessionId });
      await issueService(db).update(issueId, { status: "todo", actorUserId: t.owner });
      await wake();
      const runs = await t.drain();
      // Mentions annotate only, even on a runnable task.
      if (reason === "issue_comment_mentioned") {
        expect(runs).toHaveLength(3);
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
      } else {
        expect(runs[3]).toMatchObject({ status: "succeeded", nativeSessionId: t.crashed.nativeSessionId });
        expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume, t.resume]);
      }
    }, 60_000);
});
