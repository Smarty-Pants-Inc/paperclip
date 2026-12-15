import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, companies, companyMemberships, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { recheckQueuedRunInteractions } from "../services/agent-interaction-delivery.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness, type QueuedCommentsDb } from "./helpers/issue-queued-comments-harness.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const assignment = { wakeReason: "issue_assigned", source: "issue.create", wakeSource: "assignment", wakeTriggerDetail: "system" };

// A task's assignment run waits behind the agent's only slot, held by another task's run.
describeEmbeddedPostgres("cancel a message written while the task's assignment run is queued", () => {
  const h = createIssueQueuedCommentsHarness("paperclip-cancel-queued-assignment-");

  async function seed(db: QueuedCommentsDb, options: {
    wakeStatus?: "queued" | "claimed" | "deferred_issue_execution";
    wakeContext?: Record<string, unknown>;
    runContext?: Record<string, unknown>;
    runResponsibleUserId?: string;
    liveRunContext?: Record<string, unknown>;
    note?: string;
    noteCreatedAt?: Date;
  } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), holderId = randomUUID(), taskId = randomUUID();
    const holderRunId = randomUUID(), runId = randomUUID(), wakeId = randomUUID(), noteId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Cancel Test Company", issuePrefix: "CAN",
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pilot", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: {}, permissions: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "queue-owner",
      status: "active", membershipRole: "operator" });
    await db.insert(heartbeatRuns).values({ id: holderRunId, companyId, agentId, invocationSource: "assignment",
      status: "running", runtimeMode: "native", startedAt: new Date(), contextSnapshot: { issueId: holderId } });
    await db.insert(issues).values({ id: holderId, companyId, identifier: "CAN-1", title: "Holder", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, executionRunId: holderRunId });
    const ids = (context: Record<string, unknown> | undefined) => JSON.parse(JSON.stringify(context ?? {}).replaceAll("NOTE", noteId));
    const wakeContext = { issueId: taskId, taskId, ...assignment, ...ids(options.wakeContext) };
    const runContext = { issueId: taskId, taskId, ...assignment, ...ids(options.runContext ?? options.wakeContext) };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "assignment",
      triggerDetail: "system", reason: "issue_assigned", status: options.wakeStatus ?? "queued",
      runId: options.wakeStatus === "deferred_issue_execution" ? null : runId,
      requestedByActorType: "user", requestedByActorId: "queue-owner",
      payload: { issueId: taskId, mutation: "create", _paperclipWakeContext: wakeContext } });
    // A deferred wake waits behind a live run of the task itself; a queued or claimed one owns a queued run.
    await db.insert(heartbeatRuns).values(options.wakeStatus === "deferred_issue_execution"
      ? { id: runId, companyId, agentId, invocationSource: "on_demand", status: "running", runtimeMode: "native",
        startedAt: new Date(), contextSnapshot: { issueId: taskId, ...ids(options.liveRunContext) } }
      : { id: runId, companyId, agentId, invocationSource: "assignment", triggerDetail: "system", status: "queued",
        wakeupRequestId: wakeId, contextSnapshot: runContext, responsibleUserId: options.runResponsibleUserId ?? null });
    await db.insert(issues).values({ id: taskId, companyId, identifier: "CAN-2", title: "Task", status: "todo",
      priority: "medium", assigneeAgentId: agentId, executionRunId: runId, executionLockedAt: new Date() });
    if (options.note) await db.insert(issueComments).values({ id: noteId, companyId, issueId: taskId, authorType: "user",
      authorUserId: "queue-owner", body: options.note, ...(options.noteCreatedAt ? { createdAt: options.noteCreatedAt } : {}) });
    return { companyId, agentId, taskId, runId, wakeId, noteId, app: h.app(companyId) };
  }

  const read = async (f: Awaited<ReturnType<typeof seed>>) => ({
    run: (await h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!,
    wake: (await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wakeId)))[0]!,
  });

  // The board cancels a message discarded while its save is in flight as soon as the save answers.
  it("cancels the message at once and still runs the assignment without it", async () => {
    const f = await seed(h.db);
    const saved = await request(f.app).post(`/api/issues/${f.taskId}/comments`)
      .send({ body: "TEST discarded note", clientRequestId: randomUUID() });
    expect(saved.status).toBe(201);
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${saved.body.id}?mode=cancel`);
    expect({ status: cancel.status, body: cancel.body }).toMatchObject({ status: 200, body: { id: saved.body.id } });

    expect(await h.db.select().from(issueComments).where(eq(issueComments.id, saved.body.id))).toEqual([]);
    const { run, wake } = await read(f);
    expect(run).toMatchObject({ status: "queued", contextSnapshot: expect.objectContaining(assignment) });
    expect(JSON.stringify(run.contextSnapshot)).not.toContain(saved.body.id);
    expect(wake).toMatchObject({ status: "queued", runId: f.runId });
    expect(JSON.stringify(wake.payload)).not.toContain(saved.body.id);
  });

  // A message merged into a deferred assignment keeps the assignment only in wakeReasons.
  it("keeps the assignment when the last message of a merged assignment wake is discarded", async () => {
    const merged = { wakeReason: "issue_commented", wakeReasons: ["issue_assigned", "issue_commented"], source: "issue.comment",
      wakeCommentId: "NOTE", commentId: "NOTE", wakeCommentIds: ["NOTE"] };
    // The note's author became the run's responsible user when the run was made with the note.
    const f = await seed(h.db, { wakeContext: merged, note: "TEST merged note", runResponsibleUserId: "queue-owner" });
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${f.noteId}?mode=cancel`);
    expect(cancel.status).toBe(200);
    const { run, wake } = await read(f);
    // The kept run resolves its identity again at claim, as an assignment without the note.
    expect(run).toMatchObject({ status: "queued", responsibleUserId: null,
      contextSnapshot: expect.objectContaining({ wakeReason: "issue_assigned" }) });
    expect(JSON.stringify(run.contextSnapshot)).not.toContain(f.noteId);
    expect(wake.status).toBe("queued");
  });

  // Still deferred behind a live run of the task: the wake starts its run later from its own context.
  it("restores the assignment on a deferred merged wake when its last message is discarded", async () => {
    const merged = { wakeReason: "issue_commented", wakeReasons: ["issue_assigned", "issue_commented"], source: "issue.comment",
      wakeCommentId: "NOTE", commentId: "NOTE", wakeCommentIds: ["NOTE"] };
    const f = await seed(h.db, { wakeStatus: "deferred_issue_execution", wakeContext: merged, note: "TEST deferred note" });
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${f.noteId}?mode=cancel`);
    expect(cancel.status).toBe(200);
    const { wake } = await read(f);
    expect(wake).toMatchObject({ status: "deferred_issue_execution",
      payload: { _paperclipWakeContext: expect.objectContaining({ wakeReason: "issue_assigned" }) } });
    expect(JSON.stringify(wake.payload)).not.toContain(f.noteId);
  });

  // A claim activated the run's identity with the message on it, then the run went back to the queue before launch.
  it("keeps a message on a requeued assignment run whose identity a claim already activated", async () => {
    const listed = { wakeCommentIds: ["NOTE"] };
    const f = await seed(h.db, { wakeContext: listed, note: "TEST claimed note" });
    await h.db.update(heartbeatRuns).set({ activeIdentityContextId: randomUUID() }).where(eq(heartbeatRuns.id, f.runId));
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${f.noteId}?mode=cancel`);
    expect(cancel.status).toBe(409);
    expect(await h.db.select().from(issueComments).where(eq(issueComments.id, f.noteId))).toHaveLength(1);
    expect((await read(f)).run).toMatchObject({ status: "queued" });
  });

  // The message's save also left a coalesced receipt on the run. An agent that refuses messages of unknown origin
  // must not have its assignment cancelled for a message that was discarded.
  it("removes a discarded message from the run's coalesced receipts", async () => {
    const listed = { wakeCommentIds: ["NOTE"] };
    const f = await seed(h.db, { wakeContext: listed, note: "TEST receipt note" });
    await h.db.update(agents).set({ permissions: { interactions: { canReceiveCommentsFromAgents: false } } })
      .where(eq(agents.id, f.agentId));
    await h.db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      reason: "issue_execution_same_name", status: "coalesced", runId: f.runId, finishedAt: new Date(),
      payload: { issueId: f.taskId, commentId: f.noteId,
        _paperclipWakeContext: { issueId: f.taskId, wakeReason: "issue_commented", wakeCommentId: f.noteId, wakeCommentIds: [f.noteId] } } });
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${f.noteId}?mode=cancel`);
    expect(cancel.status).toBe(200);
    const recheck = await recheckQueuedRunInteractions(h.db, (await read(f)).run);
    expect(recheck.denied).toBe(false);
    expect((await read(f)).run).toMatchObject({ status: "queued" });
  });

  // A message the task's live run lists is in that run's prompt: Discard says it is too late and keeps it.
  it("refuses to discard a waiting message the live run already received", async () => {
    const waiting = { wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: "NOTE", commentId: "NOTE",
      wakeCommentIds: ["NOTE"] };
    const f = await seed(h.db, { wakeStatus: "deferred_issue_execution", wakeContext: waiting, note: "TEST received note",
      liveRunContext: { wakeReason: "issue_assigned", wakeCommentIds: ["NOTE"] } });
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${f.noteId}?mode=cancel`);
    expect(cancel.status).toBe(409);
    expect(await h.db.select().from(issueComments).where(eq(issueComments.id, f.noteId))).toHaveLength(1);
    expect((await read(f)).wake.status).toBe("deferred_issue_execution");
  });

  // A message older than the live run that the run does not list waits for the next run: it can still be discarded.
  it("discards a waiting message older than the live run when that run does not list it", async () => {
    const waiting = { wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: "NOTE", commentId: "NOTE",
      wakeCommentIds: ["NOTE"] };
    const f = await seed(h.db, { wakeStatus: "deferred_issue_execution", wakeContext: waiting, note: "TEST waiting note",
      noteCreatedAt: new Date(Date.now() - 60_000), liveRunContext: { wakeReason: "issue_assigned" } });
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${f.noteId}?mode=cancel`);
    expect(cancel.status).toBe(200);
    expect(await h.db.select().from(issueComments).where(eq(issueComments.id, f.noteId))).toEqual([]);
  });

  // Written before this change: the message is on the queued run, but the assignment's wake does not list it.
  it("cancels a message its queued assignment run holds but its wake does not list", async () => {
    const f = await seed(h.db, { runContext: { wakeCommentId: "NOTE", commentId: "NOTE", wakeCommentIds: ["NOTE"],
      wakeReason: "issue_commented" }, note: "TEST earlier note" });
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${f.noteId}?mode=cancel`);
    expect(cancel.status).toBe(200);
    const { run, wake } = await read(f);
    expect(run).toMatchObject({ status: "queued", contextSnapshot: expect.objectContaining(assignment) });
    expect(JSON.stringify(run.contextSnapshot)).not.toContain(f.noteId);
    expect(wake.status).toBe("queued");
  });

  // A requeued assignment whose wake is still claimed and lists no message yet. The run can show the task thread to the
  // agent once it starts, so the first message joins the run as on the base, and Discard honestly refuses it.
  it("folds the first message into a requeued assignment run whose wake is still claimed, and refuses its discard", async () => {
    const f = await seed(h.db, { wakeStatus: "claimed" });
    const saved = await request(f.app).post(`/api/issues/${f.taskId}/comments`)
      .send({ body: "TEST first note", clientRequestId: randomUUID() });
    expect(saved.status).toBe(201);
    const cancel = await request(f.app).delete(`/api/issues/${f.taskId}/comments/${saved.body.id}?mode=cancel`);
    expect(cancel.status).toBe(409);
    const { run, wake } = await read(f);
    expect(run).toMatchObject({ status: "queued" });
    expect(JSON.stringify(run.contextSnapshot)).toContain(saved.body.id);
    expect(wake.status).toBe("claimed");
    expect(await h.db.select().from(issueComments).where(eq(issueComments.id, saved.body.id))).toHaveLength(1);
    expect(await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.status, "deferred_issue_execution")))
      .toEqual([]);
  });

  // A requeued run whose wake is still claimed: its wake's list is what the run takes when it is claimed again.
  it("keeps a message out of a requeued run whose claimed wake cannot list it", async () => {
    const listed = { wakeCommentId: "NOTE", commentId: "NOTE", wakeCommentIds: ["NOTE"] };
    const f = await seed(h.db, { wakeStatus: "claimed", wakeContext: listed, note: "TEST first note" });
    const saved = await request(f.app).post(`/api/issues/${f.taskId}/comments`)
      .send({ body: "TEST second note", clientRequestId: randomUUID() });
    expect(saved.status).toBe(201);
    const { run, wake } = await read(f);
    expect(run.contextSnapshot).toMatchObject({ wakeCommentIds: [f.noteId] });
    expect(wake.payload).toMatchObject({ _paperclipWakeContext: { wakeCommentIds: [f.noteId] } });
    const waiting = (await h.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.agentId)))
      .filter((row) => row.id !== f.wakeId && JSON.stringify(row.payload).includes(saved.body.id));
    expect(waiting.map((row) => row.status)).toEqual(["deferred_issue_execution"]);
  });
});
