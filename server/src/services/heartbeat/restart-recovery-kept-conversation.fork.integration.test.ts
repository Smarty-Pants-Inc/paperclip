// Fork: recovery may keep a verified checkpoint, never change the requester.
// Real PostgreSQL, authenticated HTTP, heartbeat, Runner and session publication.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect } from "vitest";
import {
  agents, agentTaskSessions, agentWakeupRequests, principalPermissionGrants, heartbeatRunEvents, heartbeatRuns,
  issueComments, issues, nativeRunFinalizations, runIdentityContexts,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt, waitForCondition } from "../../__tests__/helpers/native-restart.js";
import { boardAuthService } from "../board-auth.js";
import { aiConnectionService } from "../ai-connections.js";
import { currentControllerProcessStamp } from "../controller-process-identity.js";
import { SERVER_RESTART_RETRY_MAX_ATTEMPTS } from "../execution-recovery-attempt.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { issueService } from "../issues.js";
import { requestTaskRetry } from "../task-retry.js";
import { BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS } from "./retries.js";
import { requestInterruptedNativeTurnRetry } from "./restart-interrupted-turn.js";
import { holdAgentStarts } from "../../__tests__/helpers/hold-agent-starts.fork.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";

describeEmbeddedPostgres("restart recovery of a task with a kept native conversation", () => {
  const box = useRestartRecovery();
  const {
    drain, opens, runs, wakeWhere, taskWhere, taskWakes, exitEvent,
    openBoard, occupySlot, taskDirectory, interrupted, record, retry, park,
    settlePrelaunchFailure, lostUpload, peerSend, sendAfterClaim,
  } = box;

  realProcessIt("does not make a warned picture a new request on automatic recovery", async () => {
    const { db, companyId, owner } = box.current();
    const f = await interrupted({ actor: owner, writer: owner, hold: true, afterTurn: "native_session_interrupted" });
    const [warning] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "system",
      body: "Your agent may have missed a file." }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [f.commentId]: { status: "acknowledged" } },
      fileReadNotices: { [f.commentId]: warning!.id } } }).where(eq(heartbeatRuns.id, f.runId));
    const release = await occupySlot();
    try {
      await record(f);
      const next = (await runs(f.issueId)).at(-1)!;
      expect(next).toMatchObject({ status: "queued", retryOfRunId: f.runId });
      expect(next.contextSnapshot?.wakeCommentIds ?? []).not.toContain(f.commentId);
    } finally { await release(); }
  }, 60_000);

  realProcessIt.each(["system", "person"])(
    "a handover keep still resumes when a late message waits for %s delivery", async path => {
    const { db, companyId, agentId, commenter, heartbeat } = box.current();
    const f = await interrupted({ actor: commenter, writer: commenter, hold: true });
    await db.update(heartbeatRuns).set({ errorCode: "native_warm_owner_handover_timeout", error: "native_warm_owner_handover_timeout" })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    await db.update(nativeRunFinalizations).set({ failureCode: "native_warm_owner_handover_timeout" })
      .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, f.runId)));
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await park(f);
    const release = await occupySlot();
    if (path === "system") {
      await deliverReconciledExecutions(db, heartbeat.wakeup);
    } else {
      const later = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user", authorUserId: commenter,
        body: "A separate instruction after settlement." }).returning();
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: commenter, payload: { issueId: f.issueId, commentId: later[0]!.id },
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeCommentId: later[0]!.id, source: "issue.comment" } });
    }
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", retryOfRunId: f.runId });
    expect(carrier.contextSnapshot?.wakeCommentIds).toContain(f.commentId);
    expect(carrier.contextSnapshot?.wakeReason).toBe(path === "system" ? "issue_recovery_action_restored" : "issue_commented");
    await release();
    await drain();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    expect(await runs(f.issueId)).toHaveLength(3);
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/resume:thread-${f.prior.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["queued then B answer", "A answer then B answer", "A answer then B message", "A message then B answer",
    "B after claim", "A message then system notice", "A answer only", "agent note only"])(
    "a recorded restart checks the task beyond the claimed ids: %s", async order => {
    const { db, companyId, agentId, owner, commenter, heartbeat } = box.current();
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    const release = await occupySlot();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const { issueThreadInteractionService } = await import("../issue-thread-interactions.js");
    const cards = issueThreadInteractionService(db);
    const issue = { companyId, id: f.issueId };
    const makeCard = (label: string) => cards.create(issue, {
      kind: "ask_user_questions", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "report", prompt: label,
        selectionMode: "single", required: true, options: [{ id: "april", label: "April" }, { id: "may", label: "May" }] }] },
    }, { agentId });
    const response = { answers: [{ questionId: "report", optionIds: ["april"] }] };
    const browser = await openBoard(owner, true);
    if (order.startsWith("A answer")) {
      const first = await makeCard("First report?");
      await browser.post(`/api/issues/${f.issueId}/interactions/${first.id}/respond`).send(response).expect(200);
      await waitForCondition("A's answer delivers recovery", async () => (await runs(f.issueId)).at(-1)?.contextSnapshot?.interactionId === first.id);
    } else if (order.startsWith("A message")) {
      const first = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: "Check the report." }).expect(201);
      await waitForCondition("A's comment delivers recovery", async () => (await runs(f.issueId)).at(-1)?.contextSnapshot?.wakeCommentId === first.body.id);
    } else {
      await deliverReconciledExecutions(db, heartbeat.wakeup);
    }
    const queued = (await runs(f.issueId)).at(-1)!;
    expect(queued).toMatchObject({ status: "queued", retryOfRunId: f.runId });
    // Commit the later input through its service, before its own wake is
    // delivered. It is already visible to the task history in the first turn.
    const notes = issueService(db);
    const secondMessage = () => notes.addComment(f.issueId, "Use the revised report.", { userId: commenter }, { authorType: "user" });
    if (order.endsWith("B answer")) {
      const second = await makeCard("Second report?");
      await cards.answerQuestions(issue, second.id, response, { userId: commenter });
      expect(queued.contextSnapshot?.interactionId).not.toBe(second.id);
    } else if (order.endsWith("B message")) {
      expect((await secondMessage()).authorUserId).toBe(commenter);
    } else if (order === "B after claim") {
      box.afterClaim = async id => {
        if (id !== queued.id) return;
        expect((await runs(f.issueId)).at(-1)?.status).toBe("running");
        expect((await secondMessage()).authorUserId).toBe(commenter);
      };
    } else if (order.endsWith("system notice")) {
      await notes.addComment(f.issueId, "Recovery was recorded.", {}, { authorType: "system" });
    } else if (order === "agent note only") {
      await notes.addComment(f.issueId, "Report ready.", { agentId }, { authorType: "agent" });
    }
    await release();
    await drain();
    const next = (await runs(f.issueId)).find(row => row.id === queued.id)!;
    expect(next.status).toBe("succeeded");
    const keep = !order.includes("B ");
    expect(next.nativeSessionId === f.prior.nativeSessionId).toBe(keep);
    expect((await opens())[1]).toBe(`${keep ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`);
  }, 60_000);

  realProcessIt.each(["delivers", "joins queued", "email"])(
    "an outside message without a linked person starts fresh: %s", async order => {
    const { db, companyId, agentId, owner, heartbeat } = box.current();
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    const release = await occupySlot();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    if (order === "joins queued") await deliverReconciledExecutions(db, heartbeat.wakeup);
    const before = await runs(f.issueId);
    expect(before).toHaveLength(order === "joins queued" ? 3 : 2);
    // Start at the inbound comment write. No external mailbox or sender credentials.
    const text = "Check the incoming letter once.";
    const note = await issueService(db).addComment(f.issueId, text, {}, { authorType: "system" });
    expect(note).toMatchObject({ authorType: "system", authorUserId: null });
    const email = order === "email";
    await heartbeat.wakeup(agentId, {
      source: "automation", triggerDetail: "callback", reason: email ? "email_received" : "issue_commented",
      requestedByActorType: "system", requestedByActorId: email ? "agentmail" : "external",
      payload: { issueId: f.issueId, commentId: note.id },
      contextSnapshot: { issueId: f.issueId, wakeCommentId: note.id, ...(email ? { emailEndpointId: randomUUID() } : {}) },
      ...(email ? { idempotencyKey: `email:${randomUUID()}`, allowRunCoalescing: false,
        issueStateGuard: { statuses: ["todo", "in_progress", "blocked", "in_review"], assigneeAgentId: agentId } } : {}),
    });
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", retryOfRunId: f.runId });
    if (order === "joins queued") expect(carrier.id).toBe(before.at(-1)!.id);
    expect(carrier.contextSnapshot?.wakeCommentId).toBe(note.id);
    await release();
    await drain();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const delivered = await db.select({ id: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
    expect(delivered).toEqual([{ id: carrier.id }]);
    const all = await runs(f.issueId);
    expect(all).toHaveLength(3);
    const next = all.at(-1)!;
    expect(next.status).toBe("succeeded");
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
    expect((await opens()).slice(1)).toEqual([`thread/start:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt("an agent comment joining a recorded restart does not change its person", async () => {
    const { db, companyId, owner, heartbeat } = box.current();
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    const release = await occupySlot();
    await record(f);
    const queued = (await runs(f.issueId)).at(-1)!;
    expect(queued.status).toBe("queued");
    const id = await peerSend(f.issueId);
    const joined = (await runs(f.issueId)).at(-1)!;
    expect(joined.id).toBe(queued.id);
    expect(joined.contextSnapshot?.wakeCommentIds).toContain(id);
    await release();
    await drain();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const deliveries = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position('Inspect the peer ledger.' in ${heartbeatRunEvents.payload}::text) > 0`));
    expect(deliveries).toEqual([{ run: queued.id }]);
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/resume:thread-${f.prior.nativeSessionId}`]);
  }, 60_000);

  realProcessIt("an agent comment on the interrupted source keeps its conversation, also when the agent worked for somebody else", async () => {
    const { db, companyId, agentId, owner, heartbeat } = box.current();
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep the original opening", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true, reason: "manual",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, taskId: issueId } });
    await drain();
    await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
    const release = await occupySlot();
    const id = await peerSend(issueId);
    box.prelaunchFailure = "restart";
    await release();
    await drain();
    box.prelaunchFailure = null;
    const [first, lost] = await runs(issueId);
    expect(lost).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", contextSnapshot: { wakeCommentIds: [id] } });
    await settlePrelaunchFailure(issueId, lost!.id);
    expect(await ensureFreshContinuation(db, { companyId, runId: lost!.id, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const next = (await runs(issueId)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: owner, contextSnapshot: { wakeCommentIds: [id] } });
    expect(next.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(next.nativeSessionId).toBe(first!.nativeSessionId);
    expect(await opens()).toEqual([`thread/start:thread-${first!.nativeSessionId}`, `thread/resume:thread-${first!.nativeSessionId}`]);
  },60_000);

  realProcessIt.each(["same person", "second person"])(
    "a recorded restart checks the card answer's resolver: %s", async order => {
    const { db, companyId, agentId, owner, commenter, heartbeat } = box.current();
    const author = order === "same person" ? owner : commenter;
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const { issueThreadInteractionService } = await import("../issue-thread-interactions.js");
    const card = await issueThreadInteractionService(db).create({ id: f.issueId, companyId }, {
      kind: "ask_user_questions", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "scope", prompt: "Which report?",
        selectionMode: "single", required: true, options: [{ id: "current", label: "Current" }, { id: "all", label: "All" }] }] },
    }, { agentId });
    const browser = await openBoard(author, true);
    const release = await occupySlot();
    const result = await browser.post(`/api/issues/${f.issueId}/interactions/${card.id}/respond`)
      .send({ answers: [{ questionId: "scope", optionIds: ["current"] }] });
    expect(result.status, result.body.error).toBe(200);
    expect(result.body.resolvedByUserId).toBe(author);
    await waitForCondition("the answer delivers the recovery", async () => (await taskWakes(f.issueId))
      .some(w => w.payload?.interactionId === card.id && w.runId != null));
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", retryOfRunId: f.runId, contextSnapshot: { interactionId: card.id } });
    await release();
    await drain();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const all = await runs(f.issueId);
    expect(all).toHaveLength(3);
    const next = all.at(-1)!;
    expect(next).toMatchObject({ id: carrier.id, status: "succeeded" });
    expect(next.nativeSessionId === f.prior.nativeSessionId).toBe(author === owner);
    expect((await opens()).slice(1)).toEqual([`${author === owner ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["same person", "second person", "second person, personal accounts", "same person joins queued", "mixed authors"])(
    "only the interrupted person's Send keeps a recorded restart: %s", async order => {
    const { db, companyId, agentId, owner, commenter, heartbeat } = box.current();
    let { grantId } = box.current();
    const mixed = order === "mixed authors";
    const author = order.startsWith("second person") || mixed ? commenter : owner;
    const keep = author === owner;
    if (order === "second person, personal accounts") {
      const accounts = aiConnectionService(db);
      for (const person of [owner, commenter]) {
        const key = `personal-fixture-${randomUUID()}`;
        const saved = await accounts.save(companyId, person, { provider: "openai", method: "api_key", ownership: "personal",
          name: "Personal", apiKey: key, agentIds: [], allAgents: true }, key);
        await accounts.setDefault(companyId, person, saved.grantId);
        if (person === owner) grantId = saved.grantId;
        else expect(saved.grantId).not.toBe(grantId);
      }
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 },
        aiConnection: { provider: "openai", method: "api_key", mode: "responsible_user" } } })
        .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    }
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    expect(f.prior.contextSnapshot?.aiConnection).toMatchObject({ grantId });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const browser = await openBoard(author, true);
    const release = await occupySlot();
    const queued = order.endsWith("joins queued");
    if (queued) await deliverReconciledExecutions(db, heartbeat.wakeup);
    const waiting = (await runs(f.issueId)).at(-1)!;
    if (queued) expect(waiting.status).toBe("queued");
    const text = "Check the bronze ledger once.";
    const sent = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: text }).expect(201);
    expect(sent.body.authorUserId).toBe(author);
    await waitForCondition("the signed-in message reaches the queue", async () => (await taskWakes(f.issueId))
      .some(w => w.payload?.commentId === sent.body.id && w.runId != null));
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", retryOfRunId: f.runId });
    if (queued) expect(carrier.id).toBe(waiting.id);
    if (mixed) {
      // The last author matches. Checking just that one would miss the earlier Send.
      const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: owner, name: "Second Send" });
      const later = await request(box.api!).post(`/api/issues/${f.issueId}/comments`).set("Authorization", `Bearer ${token}`)
        .set("Origin", "http://127.0.0.1:3100").send({ body: "Also check the dates." }).expect(201);
      await waitForCondition("both messages are in the opening", async () => {
        const ids = (await runs(f.issueId)).find(row => row.id === carrier.id)?.contextSnapshot?.wakeCommentIds;
        return Array.isArray(ids) && ids.includes(sent.body.id) && ids.includes(later.body.id);
      });
    }
    await release();
    await drain();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const delivered = await db.select({ id: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
    expect(delivered).toEqual([{ id: carrier.id }]);
    const all = await runs(f.issueId);
    expect(all).toHaveLength(3);
    const next = all.at(-1)!;
    // Recovery still acts for the interrupted person, not the author of the new message.
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: owner,
      contextSnapshot: { aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${owner}:`) } } });
    expect(next.nativeSessionId === f.prior.nativeSessionId).toBe(keep);
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`,
      `${keep ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt("a second person's message waits behind a queued restart and starts a run of its own", async () => {
    const { db, companyId, owner, commenter, heartbeat } = box.current();
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const browser = await openBoard(commenter, true);
    const release = await occupySlot();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const waiting = (await runs(f.issueId)).at(-1)!;
    expect(waiting).toMatchObject({ status: "queued", retryOfRunId: f.runId });
    const text = "Check the bronze ledger once.";
    const sent = await browser.post(`/api/issues/${f.issueId}/comments`).send({ body: text }).expect(201);
    await waitForCondition("the message waits for its own run", async () => (await taskWakes(f.issueId))
      .some(w => w.payload?.commentId === sent.body.id && w.status === "deferred_issue_execution"));
    await release();
    await waitForCondition("the message's own run ends", async () => {
      await drain();
      return (await runs(f.issueId)).some(run => run.contextSnapshot?.wakeCommentId === sent.body.id && run.status === "succeeded");
    });
    const all = await runs(f.issueId), own = all.at(-1)!;
    expect(all).toHaveLength(4);
    expect(all.at(-2)).toMatchObject({ id: waiting.id, status: "succeeded", responsibleUserId: owner });
    expect(own).toMatchObject({ responsibleUserId: commenter, contextSnapshot: { wakeCommentIds: [sent.body.id] } });
    expect(await db.select({ id: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`))).toEqual([{ id: own.id }]);
  }, 60_000);

  // The agent stays full from here to the end, and what people wrote starts all the same. So a second person can write
  // before the first one's turn, and while it runs. Whose words are in which turn, and for whom does each turn act? The
  // answers are those of an agent with room. A's own conversation is never opened again once B has written.
  type TurnOf = { words: string[]; actsFor: string; account: string };
  const forA = (...words: string[]): TurnOf => ({ words, actsFor: "A", account: "A" }), forB: TurnOf = { words: ["B"], actsFor: "B", account: "B" };
  realProcessIt.each([
    ["B behind A's queued restart", [forA(), forB]],
    // The restart that takes up a message acts for the interrupted person, whoever wrote it ("second person" above).
    ["B then A before the start", [forA("A", "B")]],
    ["B in A's turn", [forA("A"), forB]],
    ["A in B's turn", [forA("A", "B")]],
  ] as Array<[string, TurnOf[]]>)(
    "two people write after a restart while the agent is full: %s", async (order, expected) => {
    const { db, companyId, agentId, owner, commenter, heartbeat } = box.current();
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await openBoard(owner, true);
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running",
      contextSnapshot: { issueId: other!.id } }).returning();
    const words = { A: "Check the bronze ledger once.", B: "Check the silver ledger once." };
    const send = async (who: "A" | "B") => {
      const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: who === "A" ? owner : commenter, name: who });
      const sent = await request(box.api!).post(`/api/issues/${f.issueId}/comments`).set("Authorization", `Bearer ${token}`)
        .set("Origin", "http://127.0.0.1:3100").send({ body: words[who] }).expect(201);
      await waitForCondition(`${who}'s message is saved`, async () => (await taskWakes(f.issueId))
        .some(w => w.payload?.commentId === sent.body.id));
    };
    // The HTTP app has no provider of its own. The fixture's heartbeat starts what the app saved.
    const start = await holdAgentStarts(db, agentId);
    const [first, second] = order === "B in A's turn" ? ["A", "B"] as const : ["B", "A"] as const;
    if (order === "B behind A's queued restart") await deliverReconciledExecutions(db, heartbeat.wakeup);
    await send(first);
    if (order === "B then A before the start") await send(second);
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", retryOfRunId: f.runId });
    if (order.endsWith("turn")) box.afterClaim = async id => { if (id === carrier.id) await send(second); };
    await heartbeat.drainActiveRunExecutions();
    await start();
    const texts = order === "B behind A's queued restart" ? [words.B] : [words.A, words.B];
    const turns = async () => db.select({ id: heartbeatRunEvents.runId, text: sql<string>`${heartbeatRunEvents.payload}::text` })
      .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted")));
    await waitForCondition("every message was delivered", async () => {
      await drain();
      const open = (await runs(f.issueId)).some(run => ["queued", "running"].includes(run.status));
      const submitted = await turns();
      return !open && texts.every(text => submitted.some(turn => turn.text.includes(text)));
    });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, busy!.id)))[0]!.status).toBe("running");
    const submitted = await turns();
    const next = (await runs(f.issueId)).slice(2);
    expect(next.map(run => ({
      words: Object.entries(words).filter(([, text]) => submitted.some(turn => turn.id === run.id && turn.text.includes(text))).map(([who]) => who),
      actsFor: run.responsibleUserId === owner ? "A" : run.responsibleUserId === commenter ? "B" : "nobody",
      account: (run.contextSnapshot?.aiConnection as { sessionIdentity?: string } | undefined)?.sessionIdentity?.split(":")[1] === owner ? "A" : "B",
    }))).toEqual(expected);
    expect(next.map(run => [run.status, run.nativeSessionId === f.prior.nativeSessionId])).toEqual(next.map(() => ["succeeded", false]));
    for (const text of Object.values(words)) expect(submitted.filter(turn => turn.text.includes(text)).length).toBeLessThanOrEqual(1);
  }, 60_000);

  realProcessIt.each(["same account", "different account"])(
    "a signed-in Send parked between settlement and delivery starts fresh once: %s", async account => {
    const { db, companyId, agentId, owner, commenter, grantId, heartbeat } = box.current();
    const f = await interrupted({ actor: owner, writer: owner, hold: true });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: commenter, permissionKey: "agents:create" });
    const sender = await openBoard(commenter);
    const paused = await sender.post(`/api/agents/${agentId}/pause`).send({});
    expect(paused.status, paused.body.error).toBe(200);
    const text = "Check the amber ledger once.";
    const comment = await sender.post(`/api/issues/${f.issueId}/comments`).send({ body: text }).expect(201);
    await waitForCondition("the second person's wake is parked", async () => (await taskWakes(f.issueId))
      .some(w => w.payload?.commentId === comment.body.id && w.status === "deferred_issue_execution"));
    const same = account === "same account";
    let expectedGrant = grantId;
    if (!same) {
      const next = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key", ownership: "shared",
        name: "Different account", apiKey: "fixture-other", agentIds: [], allAgents: true }, `other-${agentId}`);
      expectedGrant = next.grantId;
      await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 },
        aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...next } } })
        .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    }
    const release = await occupySlot();
    const resumed = await sender.post(`/api/agents/${agentId}/resume`).send({});
    expect(resumed.status, resumed.body.error).toBe(200);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await release();
    await drain();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const all = await runs(f.issueId);
    const next = all.at(-2)!, own = all.at(-1)!;
    const deliveries = await db.select({ run: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
    expect(all).toHaveLength(4);
    // Once, in the run of its author: the interrupted person's new conversation doesn't have it in its history either.
    expect(deliveries).toEqual([{ run: own.id }]);
    expect(own).toMatchObject({ status: "succeeded", responsibleUserId: commenter, contextSnapshot: { wakeCommentIds: [comment.body.id] } });
    // The recorded system wake still acts for the interrupted person, not
    // the message's author. It cannot take that person's old conversation.
    expect(comment.body.authorUserId).toBe(commenter);
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: owner,
      contextSnapshot: { forceFreshSession: true, aiConnection: { sessionIdentity: expect.stringContaining(`${expectedGrant}:${owner}:`) } } });
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
    expect((await opens()).slice(1)).toEqual([`thread/start:thread-${next.nativeSessionId}`, `thread/resume:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["Retry", "recorded", "upload", "upload Retry", "earlier upload", "lease Retry"])(
    "respects the interrupted run's fresh request: %s", async mode => {
    const { db, companyId, owner, heartbeat } = box.current();
    const automatic = mode.endsWith("Retry");
    const f = mode === "earlier upload" ? await lostUpload(owner, 2)
      : { ...await interrupted({ actor: owner, hold: !automatic, owned: automatic }), earlier: null };
    // The request survives in context even if preparation stops before it
    // assigns a native session. A different run still owns the old pointer.
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"forceFreshSession":true}'::jsonb`,
      ...(mode.startsWith("upload") ? { error: "Boat signed upload failed" } : {}),
      ...(mode === "lease Retry" ? { errorCode: "controller_lease_lost", error: "controller lease lost" } : {}),
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.earlier ?? f.runId)));
    if (automatic) {
      const receipt = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: owner,
        actorSource: "session", initiatedBy: "restart_recovery", observedRunId: f.runId, idempotencyKey: `native-restart:${f.runId}` });
      expect(receipt.accepted).toBe(true);
      await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
    } else {
      const release = { companyId, runId: f.runId, trigger: "held_recovery" as const };
      const decision = await ensureFreshContinuation(db, release);
      expect(decision.kind).toBe(mode.includes("upload") ? "backoff" : "continued");
      expect(decision.kind === "backoff" ? await ensureFreshContinuation(db, { ...release, now: decision.retryAt }) : decision)
        .toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
    }
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next.status).toBe("succeeded");
    expect.soft(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/start:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each([["Retry", "owner"], ["recorded", "owner"], ["Retry", "commenter"], ["recorded", "commenter"]])(
    "a restart without waiting input keeps the original writer's thread: %s, %s", async (mode, writer) => {
    const { owner, commenter, grantId } = box.current();
    const actor = writer === "owner" ? owner : commenter;
    const f = await interrupted({ actor, writer: actor, hold: mode === "recorded", owned: mode === "Retry" });
    if (mode === "recorded") await record(f);
    else await retry(f.runId, actor);
    await drain();
    const all = await runs(f.issueId);
    expect(all).toHaveLength(3);
    const next = all.at(-1)!;
    expect.soft(next.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect.soft(next).toMatchObject({ status: "succeeded", responsibleUserId: actor, nativeSessionId: f.prior.nativeSessionId,
      contextSnapshot: { aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${actor}:`) } } });
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`, `thread/resume:thread-${f.prior.nativeSessionId}`]);
  }, 60_000);

  realProcessIt.each(["native_session_interrupted", "native_continuation_requires_reconciliation"])(
    "a failed turn's own empty seal permits a kept conversation at isolated recovery admission: %s", async errorCode => {
    const { db, companyId, agentId, owner } = box.current();
    const f = await interrupted({ actor: owner, hold: true, afterTurn: errorCode });
    // Model a turn whose checkpoint was published before the remote Runner
    // disappeared. A fresh workspace is necessary; there is no parked message.
    const previous = f.prior.runnerProfileJson!.sessionCheckpoint as { identity: Record<string, unknown> };
    await db.update(heartbeatRuns).set({ nativeSessionId: f.prior.nativeSessionId, driverKind: f.prior.driverKind,
      runnerProfileJson: { nativeWorkspaceFinalizationOwner: "cleanup-pending",
        sessionCheckpoint: { ...previous, identity: { ...previous.identity, runId: f.runId } } },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_assigned",
        firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1", runId: f.runId, commentIds: [],
          wakeupRequestIds: [], claimedAt: new Date().toISOString() } } })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    const [saved] = await db.update(agentTaskSessions).set({ lastRunId: f.runId }).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, f.issueId))).returning();
    expect(saved!.sessionParamsJson?.sessionId).toBe(f.prior.nativeSessionId);
    await occupySlot();
    await record(f);
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next.status).toBe("queued");
    expect(next.contextSnapshot?.freshContinuationIsolation).toBeTruthy();
    expect(next.contextSnapshot?.forceFreshSession).not.toBe(true);
    expect(saved!.sessionDisplayId).toBeTruthy();
    expect(next.sessionIdBefore).toBe(saved!.sessionDisplayId);
  }, 60_000);

  realProcessIt("a parked instruction keeps its own account and stock freshness at recovery", async () => {
    const { db, companyId, owner, commenter, grantId, heartbeat } = box.current();
    const f = await interrupted({ actor: owner, hold: true });
    await park(f);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "saved_input" });
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: commenter,
      contextSnapshot: { wakeCommentIds: [f.commentId], forceFreshSession: true,
        aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${commenter}:`) } } });
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
  }, 60_000);

  realProcessIt("an automatic Retry still starts fresh when the task has no reusable workspace", async () => {
    const { owner } = box.current();
    const f = await interrupted({ actor: owner });
    await retry(f.runId, owner);
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next.status).toBe("succeeded");
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
    expect((await opens()).at(-1)).toBe(`thread/start:thread-${next.nativeSessionId}`);
  }, 60_000);

  realProcessIt.each(["parked", "parked after request", "incompatible", "person Retry"])("keeps the original fresh policy: %s", async mode => {
    const { db, companyId, commenter, heartbeat } = box.current();
    const f = await interrupted({ actor: commenter, writer: commenter });
    if (mode === "parked") await park(f);
    if (mode === "incompatible") await db.update(heartbeatRuns).set({ nativeSessionId: randomUUID() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.runId)));
    const request = mode === "person Retry" ? await requestTaskRetry({ db, companyId, issueId: f.issueId, observedRunId: f.runId,
      actorId: commenter, actorSource: "session", idempotencyKey: randomUUID() }) : await requestInterruptedNativeTurnRetry(db, f.runId);
    const id = (request as { requestId: string }).requestId;
    expect(id).toBeTruthy();
    if (mode === "parked after request") await park(f);
    const release = await occupySlot();
    await heartbeat.resumeTaskRetry(companyId, id);
    await release();
    await drain();
    const next = (await runs(f.issueId)).find(r => r.contextSnapshot?.taskRetryRequestId === id)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: commenter, contextSnapshot: { forceFreshSession: true } });
    expect(next.nativeSessionId).not.toBe(f.prior.nativeSessionId);
  }, 60_000);

  realProcessIt.each(["B before settlement", "B responsible without input", "B before two losses", "A before settlement"])(
    "a transient restart after process loss checks its person: %s", async order => {
    const { db, companyId, agentId, owner, commenter, heartbeat } = box.current();
    const issueId = randomUUID(), lost = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Interrupted ledger", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    await taskDirectory(issueId);
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", manualUserWake: true, reason: "manual",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, taskId: issueId } });
    await drain();
    const [prior] = await runs(issueId);
    expect(prior?.nativeSessionId).toBeTruthy();
    await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status: "in_progress" });
    const earlier = order === "B before two losses" ? randomUUID() : null;
    if (earlier) {
      await db.insert(heartbeatRuns).values({ id: earlier, companyId, agentId, issueId, runtimeMode: "legacy", status: "failed",
        errorCode: "process_lost", responsibleUserId: owner, executionStage: "preparing", finishedAt: new Date(), contextSnapshot: { issueId } });
      await issueService(db).addComment(issueId, "Check the cherry ledger.", { userId: commenter });
    }
    await db.insert(heartbeatRuns).values({ id: lost, companyId, agentId, issueId, runtimeMode: "legacy", status: "running",
      ...(earlier ? { retryOfRunId: earlier, scheduledRetryReason: "server_restart" } : {}),
      invocationSource: "assignment", triggerDetail: "system", responsibleUserId: owner, executionStage: "preparing",
      controllerBootId: randomUUID(), controllerProcess: { ...currentControllerProcessStamp(), processStartedAt: new Date(Date.now() - 120_000).toISOString() },
      controllerLeaseExpiresAt: sql`clock_timestamp() - interval '1 millisecond'`, startedAt: new Date(),
      runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } }, contextSnapshot: { issueId, taskId: issueId } });
    await db.update(issues).set({ executionRunId: lost }).where(taskWhere(issueId));
    const keep = order === "A before settlement";
    if (!earlier && order !== "B responsible without input") await issueService(db).addComment(issueId, "Check the cherry ledger.",
      { userId: keep ? owner : commenter });
    await heartbeat.reapOrphanedRuns();
    const [source, scheduled] = (await runs(issueId)).slice(-2);
    expect(source).toMatchObject({ status: "failed", errorCode: "process_lost", responsibleUserId: owner });
    expect(scheduled).toMatchObject({ retryOfRunId: lost, contextSnapshot: { wakeReason: "transient_failure_retry" } });
    if (order === "B responsible without input") {
      // Isolate the effective identity from the comment check. Merely changing
      // the seed user would inherit A again at dispatch. Keep retry_of_run_id.
      const identity = randomUUID();
      await db.insert(runIdentityContexts).values({ id: identity, companyId, runId: scheduled!.id, responsibleUserId: commenter,
        revision: 1, cause: "dispatch", correlationId: "dispatch", status: "accepted", acceptedAt: new Date() });
      await db.update(heartbeatRuns).set({ responsibleUserId: commenter, activeIdentityContextId: identity,
        contextSnapshot: sql`(${heartbeatRuns.contextSnapshot} - 'retryOfRunId') || jsonb_build_object('responsibleUserId', ${commenter}::text)` })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scheduled!.id)));
    }
    await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 300_000));
    await drain();
    const next = (await runs(issueId)).at(-1)!;
    expect(next).toMatchObject({ id: scheduled!.id, status: "succeeded" });
    if (order === "B responsible without input") expect(next.responsibleUserId).toBe(commenter);
    else {
      const delivered = await db.select({ id: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
        sql`position('Check the cherry ledger.' in ${heartbeatRunEvents.payload}::text) > 0`));
      expect(delivered).toEqual([{ id: next.id }]);
    }
    expect(next.nativeSessionId === prior!.nativeSessionId).toBe(keep);
    expect((await opens()).at(-1)).toBe(`${keep ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`);
  }, 60_000);

  realProcessIt.each(["A then B", "B then A", "both on shared grant", "same person", "peer note"])(
    "a queued automatic restart Retry checks the authors on its shared account: %s", async order => {
    const { db, companyId, owner, commenter, grantId } = box.current();
    const interruptedPerson = order === "B then A" ? commenter : owner;
    const keep = order === "same person" || order === "peer note";
    const sender = keep || interruptedPerson === commenter ? owner : commenter;
    const f = await interrupted({ actor: interruptedPerson, writer: interruptedPerson, owned: true });
    const release = await occupySlot();
    const receipt = await retry(f.runId, interruptedPerson);
    const queued = (await runs(f.issueId)).at(-1)!;
    expect(queued).toMatchObject({ status: "queued", contextSnapshot: { taskRetryRequestId: receipt } });
    const peer = order === "peer note";
    const text = peer ? "Inspect the peer ledger." : "Check the maple ledger once.";
    if (order === "both on shared grant") await db.insert(issueComments).values({ companyId, issueId: f.issueId,
      authorType: "user", authorUserId: owner, body: "Include the maple ledger." });
    const id = peer ? await peerSend(f.issueId) : (await (await openBoard(sender, true))
      .post(`/api/issues/${f.issueId}/comments`).send({ body: text }).expect(201)).body.id;
    await waitForCondition("message joined the queued Retry", async () => (await taskWakes(f.issueId))
      .some(w => w.payload?.commentId === id && w.runId === queued.id));
    await release();
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next).toMatchObject({ id: queued.id, status: "succeeded", contextSnapshot: { aiConnection: { grantId } } });
    const deliveries = await db.select({ id: heartbeatRunEvents.runId }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.eventType, "turn.submitted"),
      sql`position(${text} in ${heartbeatRunEvents.payload}::text) > 0`));
    expect(deliveries).toEqual([{ id: queued.id }]);
    expect(next.nativeSessionId === f.prior.nativeSessionId).toBe(keep);
    expect(await opens()).toEqual([`thread/start:thread-${f.prior.nativeSessionId}`,
      `${keep ? "thread/resume" : "thread/start"}:thread-${next.nativeSessionId}`]);
  }, 60_000);

  realProcessIt("an automatic Retry stays with the interrupted commenter when that person sends after claim", async () => {
    const { commenter } = box.current();
    const f = await interrupted({ actor: commenter });
    const release = await occupySlot();
    const id = await retry(f.runId, commenter);
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", contextSnapshot: { taskRetryRequestId: id } });
    const browser = await openBoard(commenter);
    await release();
    await sendAfterClaim(f.issueId, carrier.id, commenter, browser);
  }, 60_000);

  realProcessIt("Resume with no session IDs seals the person's post-claim Send once", async () => {
    const { db, companyId, agentId, owner, heartbeat } = box.current();
    const issueId = randomUUID(), lost = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "New task", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: owner, createdByUserId: owner });
    const controllerStarted = new Date(Date.now() - 120_000);
    await db.insert(heartbeatRuns).values({ id: lost, companyId, agentId, issueId, runtimeMode: "legacy", status: "running",
      invocationSource: "assignment", triggerDetail: "system", responsibleUserId: owner, executionStage: "preparing",
      controllerBootId: randomUUID(), controllerProcess: { ...currentControllerProcessStamp(), processStartedAt: controllerStarted.toISOString() },
      controllerLeaseExpiresAt: sql`clock_timestamp() - interval '1 millisecond'`, startedAt: new Date(),
      runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
      contextSnapshot: { issueId, taskId: issueId, executionRetryAccounting: { version: 1,
        failureRetries: BOUNDED_TRANSIENT_HEARTBEAT_RETRY_MAX_ATTEMPTS, maxTurnContinuations: 0,
        serverRestarts: SERVER_RESTART_RETRY_MAX_ATTEMPTS, serverRestartWindowStartedAt: new Date().toISOString() } } });
    await db.update(issues).set({ executionRunId: lost, status: "blocked" }).where(taskWhere(issueId));
    await heartbeat.reapOrphanedRuns();
    expect((await runs(issueId)).find(r => r.id === lost)).toMatchObject({ status: "failed", errorCode: "process_lost",
      sessionIdBefore: null, sessionIdAfter: null, nativeSessionId: null });
    const release = await occupySlot();
    const browser = await openBoard(owner);
    const selected = await browser.post(`/api/agents/${agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual",
      reason: "resume_process_lost_run", payload: { issueId, taskId: issueId, resumeFromRunId: lost } }).expect(202);
    const carrier = (await runs(issueId)).at(-1)!;
    expect(carrier).toMatchObject({ id: selected.body.id, status: "queued" });
    expect(carrier.contextSnapshot?.resumeFromRunId).toBeUndefined();
    await release();
    await sendAfterClaim(issueId, carrier.id, owner, browser);
  }, 60_000);

  realProcessIt.each(["Send", "second interruption"])("a recorded restart owes the commenter's input: %s", async mode => {
    const { db, companyId, commenter, grantId } = box.current();
    const f = await interrupted({ actor: commenter, owed: true, hold: true });
    expect((await taskWakes(f.issueId)).filter(w => w.status === "deferred_issue_execution")).toEqual([]);
    const release = await occupySlot();
    await record(f);
    await drain();
    const carrier = (await runs(f.issueId)).at(-1)!;
    expect(carrier).toMatchObject({ status: "queued", responsibleUserId: commenter, retryOfRunId: f.runId,
      contextSnapshot: { wakeCommentIds: [f.commentId] } });
    if (mode === "Send") {
      const browser = await openBoard(commenter);
      await release();
      await sendAfterClaim(f.issueId, carrier.id, commenter, browser);
      return;
    }
    // The real system receipt is bound to the comment. Interrupt this attempt
    // before its first provider turn, then use the ordinary restart hook again.
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: f.issueId,
      startedAt: new Date(), finishedAt: new Date(), errorCode: "native_session_interrupted", nativePhase: "terminal_failure",
      error: "runner_remote_process_identity_unavailable" }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, carrier.id)));
    await db.insert(heartbeatRunEvents).values(exitEvent(carrier.id, carrier.nextEventSeq));
    await db.update(agentWakeupRequests).set({ status: "finished", finishedAt: new Date() }).where(wakeWhere(carrier.wakeupRequestId!));
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(taskWhere(f.issueId));
    const id = await retry(carrier.id, commenter);
    await release();
    await drain();
    const next = (await runs(f.issueId)).at(-1)!;
    expect(next).toMatchObject({ status: "succeeded", responsibleUserId: commenter, contextSnapshot: { taskRetryRequestId: id,
      aiConnection: { sessionIdentity: expect.stringContaining(`${grantId}:${commenter}:`) } } });
  }, 60_000);
});
