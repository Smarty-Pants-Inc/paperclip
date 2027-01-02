import { randomUUID } from "node:crypto";
import { agents, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { issueRoutes } from "../routes/issues.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describe("assigned work racing a message on a finished task", () => {
  const ctx = useEmbeddedPostgres("sweep-comment");
  // Keep the real queue observable before dispatch to a provider.
  beforeEach(() => { closeProcessRunAdmission(); });
  afterEach(() => { resetProcessRunAdmissionForTests(); });

  async function reopen(first: "sweep" | "comment", outcome: "succeeded" | "failed" | "edited" = "succeeded") {
    const { db } = ctx;
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Messages");
    const previousAuthor = randomUUID();
    const at = new Date(Date.now() - 600_000);
    await db.insert(authUsers).values([userId, previousAuthor].map(id => ({
      id, name: "Writer", email: `${id}@example.invalid`, createdAt: at, updatedAt: at,
    })));
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: previousAuthor,
      status: "active", membershipRole: "operator" });
    await db.update(companies).set({ defaultResponsibleUserId: previousAuthor }).where(eq(companies.id, companyId));
    const [{ id: agentId }] = await db.insert(agents).values({ companyId, name: "Builder", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    const [{ id: issueId }] = await db.insert(issues).values({ companyId, title: "Change the heading", status: "done",
      assigneeAgentId: agentId, responsibleUserId: previousAuthor, completedAt: at }).returning();
    const [old] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: previousAuthor,
      authorType: "user", body: "Make it shorter", createdAt: at, updatedAt: at }).returning();
    const [prior] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId,
      status: outcome === "failed" ? "failed" : "succeeded", invocationSource: "automation", runtimeMode: "native", responsibleUserId: previousAuthor,
      createdAt: at, startedAt: new Date(+at + 1000), finishedAt: new Date(+at + 2000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", commentId: old.id,
        wakeCommentId: old.id, wakeCommentIds: [old.id], executionContinuation: { originCommentIds: [old.id],
          messages: [{ id: old.id, body: old.body, updatedAt: at.toISOString() }] } } }).returning();
    if (outcome === "edited") await db.update(issueComments).set({ body: "Make it longer", updatedAt: new Date(+at + 3000) })
      .where(eq(issueComments.id, old.id));
    const heartbeat = heartbeatService(db);
    const queued = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "queued")));
    const admitted = () => vi.waitFor(async () => expect(await queued()).toHaveLength(1), { timeout: 5000 });
    const claimed = Promise.withResolvers<void>();
    const sweep = assignedWorkSweep(db, { enqueueWakeup: async (id, opts) => {
      claimed.resolve();
      if (first === "comment") await admitted();
      return heartbeat.wakeup(id, opts);
    } });
    // Let the sweep see the reopening commit, before the route can enqueue the comment.
    let pass: ReturnType<typeof sweep.checkIssue> | undefined;
    const transaction = db.transaction.bind(db);
    const watched = new Proxy(db, { get: (target, key, receiver) => key !== "transaction" ? Reflect.get(target, key, receiver)
      : async (...args: Parameters<typeof transaction>) => {
        const result = await transaction(...args);
        if (!pass && (await db.select().from(issues).where(eq(issues.id, issueId)))[0].status === "todo") {
          pass = sweep.checkIssue({ companyId, issueId });
          if (first === "sweep") await pass;
          else await Promise.race([claimed.promise, pass]);
        }
        return result;
      } });
    const response = await request(routeApp(watched, actor, issueRoutes)).post(`/api/issues/${issueId}/comments`)
      .send({ body: "Now change the color", resume: true }).expect(201);
    expect(await pass).toMatchObject({ outcome: "repaired" });
    await admitted();
    await vi.waitFor(async () => expect((await queued())[0].contextSnapshot?.wakeCommentId).toBe(response.body.id));
    const [run] = await queued();
    if (first === "comment") expect(run.responsibleUserId).toBe(userId);
    const opening = await buildExecutionContinuation({ db, companyId, issueId, agentId, runId: run.id,
      context: run.contextSnapshot!, summary: null, exposeLowTrustRaw: false });
    // A queued sweep can still have the task default. Dispatch resolves the author from the joined message.
    const preparation = createHeartbeatRunPreparation(db);
    expect(await preparation.resolveResponsibleUserIdForRunContext(run, { ...run.contextSnapshot, executionContinuation: opening })).toBe(userId);
    return { opening, old, prior, run, latest: response.body.id };
  }

  it.each(["succeeded", "failed", "edited"] as const)("only carries unanswered requests (%s)", async status => {
    const { opening, old, prior, latest } = await reopen("sweep", status);
    expect(opening.trigger.sourceRunId).toBe(prior.id);
    expect(opening.messages.map(message => message.id)).toContain(old.id);
    expect(opening.originCommentIds).toEqual(status === "succeeded" ? [latest] : [latest, old.id]);
  });

  it("keeps a person's reason and source when the sweep joins their run", async () => {
    const { run, opening, latest } = await reopen("comment");
    expect(run.contextSnapshot).toMatchObject({ wakeReason: "issue_reopened_via_comment", source: "issue.comment.reopen",
      wakeSource: "automation", assignedWorkViolation: "no_pending_path" });
    expect(opening.originCommentIds).toEqual([latest]);
  });

  it.each(["user", "agent"] as const)("only preserves a person's comment wake (%s)", async author => {
    const { db } = ctx;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Comment wake");
    await db.insert(authUsers).values({ id: userId, name: "Writer", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    const [worker, peer] = await db.insert(agents).values(["Builder", "Reviewer"].map(name => ({
      companyId, name, status: "idle", adapterType: "process", adapterConfig: { command: "true" },
    }))).returning();
    const [{ id: issueId }] = await db.insert(issues).values({ companyId, title: "Check the heading", status: "todo",
      assigneeAgentId: worker.id, responsibleUserId: userId, createdAt: new Date(Date.now() - 600_000) }).returning();
    const heartbeat = heartbeatService(db);
    const pass = assignedWorkSweep(db, { enqueueWakeup: async (id, opts) => {
      const [{ id: commentId }] = await db.insert(issueComments).values({ companyId, issueId, authorType: author,
        ...(author === "user" ? { authorUserId: userId } : { authorAgentId: peer.id }), body: "Review the heading" }).returning();
      await heartbeat.wakeup(id, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: author, requestedByActorId: author === "user" ? userId : peer.id,
        payload: { issueId, commentId, mutation: "comment" }, contextSnapshot: { issueId, commentId, source: "issue.comment" } });
      return heartbeat.wakeup(id, opts);
    } });
    expect(await pass.checkIssue({ companyId, issueId })).toMatchObject({ outcome: "repaired" });
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    expect(runs).toHaveLength(1);
    expect(runs[0].contextSnapshot).toMatchObject(author === "user"
      ? { wakeReason: "issue_commented", source: "issue.comment", wakeSource: "automation" }
      : { wakeReason: "issue_assigned", source: "issue.assigned_work_invariant", wakeSource: "assignment" });
  });
});
