import { randomUUID } from "node:crypto";
import { eq, sql, type SQL } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  executionWorkspaces, heartbeatRuns, issueComments, issueExecutionDecisions, issues, issueThreadInteractions, nativeRunFinalizations,
} from "@paperclipai/db";
import { questionSetToAskUserQuestionsPayload } from "@paperclipai/shared";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { normalizeIssueExecutionPolicy } from "../services/issue-execution-policy.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("a person's issue edit loses a PostgreSQL deadlock", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("issue-edit-deadlock-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function seed(status: string, review = false) {
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const issuePrefix = `D${companyId.slice(0, 6).toUpperCase()}`;
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
    const stageId = randomUUID();
    const reviewer = { type: "user" as const, userId, agentId: null };
    const policy = review ? normalizeIssueExecutionPolicy({ stages: [
      { id: stageId, type: "review", participants: [reviewer] },
    ] }) : null;
    await db.insert(issues).values({ id: issueId, companyId, title: "Check the draft", status,
      createdByUserId: userId, issueNumber: 1, identifier: `${issuePrefix}-1`,
      assigneeAgentId: review ? null : agentId, assigneeUserId: review ? userId : null,
      executionPolicy: policy ? { ...policy } : null,
      executionState: review ? { status: "pending", currentStageId: stageId, currentStageAttemptId: randomUUID(),
        currentStageIndex: 0, currentStageType: "review", currentParticipant: reviewer, reviewRequest: null,
        returnAssignee: { type: "agent", agentId, userId: null }, completedStageIds: [],
        lastDecisionId: null, lastDecisionOutcome: null } : null,
    });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId] };
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const path = `/api/issues/${issueId}`;
    return { companyId, issueId, agentId,
      patch: (body: object) => request(app).patch(path).send(body),
      approve: () => request(app).post(`${path}/comments`).send({ body: "## Review: APPROVED" }),
      issue: async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!,
      comments: () => db.select().from(issueComments).where(eq(issueComments.issueId, issueId)),
      decisions: () => db.select().from(issueExecutionDecisions).where(eq(issueExecutionDecisions.issueId, issueId)),
      wakes: () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)),
      updates: async () => (await db.select().from(activityLog).where(eq(activityLog.entityId, issueId)))
        .filter(row => row.action === "issue.updated"),
    };
  }

  // Stall COMMIT, after the route has staged its comment, activity and callbacks. The writer
  // holding the advisory lock then asks for the issue row: PostgreSQL must break the cycle.
  async function collide(f: Awaited<ReturnType<typeof seed>>, edit: request.Test, options: {
    losses?: number; between?: SQL; comment?: boolean; serializationFailure?: boolean;
  } = {}) {
    const trigger = options.comment ? "insert on issue_comments" : "update on issues";
    const condition = options.comment ? `new.issue_id = '${f.issueId}'` : `new.id = '${f.issueId}' and old.status <> new.status`;
    const table = options.comment ? "issue_comments" : "issues";
    await db.execute(sql.raw(`
      create sequence edit_attempt;
      create function stall_edit() returns trigger language plpgsql as $$
      begin
        perform nextval('edit_attempt');
        ${options.serializationFailure ? "raise exception 'serialization failure' using errcode = '40001';" : "perform pg_advisory_xact_lock(78901);"}
        return null;
      end $$;
      create constraint trigger stall_edit after ${trigger} deferrable initially deferred
        for each row when (${condition}) execute function stall_edit();`));
    const events: string[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(f.companyId, event => {
      if (event.type === "activity.logged") events.push(String(event.payload.action));
      if (event.type === "heartbeat.run.status" && event.payload.status === "cancelled") events.push("run cancelled");
    });
    try {
      let response!: Promise<request.Response>;
      const premature: string[] = [];
      await db.transaction(async tx => {
        await tx.execute(sql`set local deadlock_timeout = '10s'`);
        await tx.execute(sql`select pg_advisory_xact_lock(78901)`);
        let finished = false;
        response = edit.then(result => { finished = true; return result; });
        for (let i = 0; i < (options.losses ?? 1); i++) {
          const deadline = Date.now() + 10_000;
          while (!finished) {
            const waiting = await tx.execute(sql`select 1 from pg_locks where locktype = 'advisory'
              and objid = 78901 and not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`);
            if (waiting.length) break;
            if (Date.now() > deadline) throw new Error("Edit never reached the commit lock");
            await new Promise(resolve => setTimeout(resolve, 10));
          }
          if (finished) break;
          premature.push(...events);
          // Release only the row lock between collisions, keeping the advisory lock.
          await tx.execute(sql`savepoint row_lock`);
          await tx.execute(sql`select id from issues where id = ${f.issueId} for update`);
          await tx.execute(sql`rollback to row_lock`);
          if (options.between) await tx.execute(options.between);
        }
      });
      const result = await response;
      const [counter] = await db.execute(sql`select case when is_called then last_value else 0 end as attempts from edit_attempt`);
      const attempts = Number(counter!.attempts);
      if (!attempts) throw new Error(`Edit did not reach COMMIT: ${result.status} ${result.body.error}`);
      expect.soft(premature, "published before commit").toEqual([]);
      return { status: result.status, attempts, events };
    } finally {
      unsubscribe();
      await db.execute(sql.raw(`drop trigger stall_edit on ${table}; drop function stall_edit(); drop sequence edit_attempt;`));
    }
  }

  it("opens a completed issue for review and publishes only the committed changes", async () => {
    const f = await seed("done");
    await db.insert(executionWorkspaces).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      mode: "isolated", strategyType: "git_worktree", name: "Old", status: "archived", cleanupReason: "issue_terminal" });
    const result = await collide(f, f.patch({ status: "in_review" }));
    expect(result).toMatchObject({ status: 200, attempts: 2 });
    expect((await f.issue()).status).toBe("in_review");
    expect(await f.updates()).toHaveLength(1);
    expect(result.events.filter(action => action === "issue.updated")).toHaveLength(1);
    expect(result.events.filter(action => action === "execution_workspace.source_issue_reopened")).toHaveLength(1);
  }, 20_000);

  it.each(["pending", "withdrawn"])("completes once and cancels only a still-pending question run (question %s)", async state => {
    const f = await seed("in_progress");
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId,
      status: "running", runtimeMode: "native", nativeIssueId: f.issueId, nativePhase: "awaiting_input",
      contextSnapshot: { issueId: f.issueId }, invocationSource: "assignment" });
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId,
      phase: "observed", recoveryState: "awaiting_evidence", leaseExpiresAt: new Date(Date.now() + 60_000) });
    await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      sourceRunId: runId, kind: "ask_user_questions", idempotencyKey: `paperclip-runner-question:${runId}:draft`,
      payload: questionSetToAskUserQuestionsPayload({ schema: "paperclip.question_set.v1", questions: [
        { id: "draft", prompt: "Which draft?", answerMode: "text", required: true },
      ] }) });
    // If the question goes away, a cancellation left over from attempt one would stop the wrong run.
    const between = state === "pending" ? undefined
      : sql`update issue_thread_interactions set status = 'cancelled' where source_run_id = ${runId}`;
    const result = await collide(f, f.patch({ status: "done" }).set("Prefer", "return=minimal"), { between });
    expect(result).toMatchObject({ status: 200, attempts: 2 });
    expect((await f.issue()).status).toBe("done");
    expect(await f.updates()).toHaveLength(1);
    expect(result.events.filter(action => action === "issue.inbox_archived")).toHaveLength(1);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    if (state === "withdrawn") {
      expect(run?.status).toBe("running");
      expect(result.events).not.toContain("run cancelled");
      expect(result.events).not.toContain("issue.thread_interaction_expired");
      return;
    }
    expect(result.events.filter(action => action === "issue.thread_interaction_expired")).toHaveLength(1);
    expect(run).toMatchObject({ status: "cancelled", resultJson: { cancelledByIssueStatus: "done" } });
    expect(result.events.filter(action => action === "run cancelled")).toHaveLength(1);
  }, 20_000);

  it("saves a structured comment once, expires one question and wakes the assignee once", async () => {
    const f = await seed("in_progress");
    // Keep the dispatch slot occupied so the real wake stays queued.
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId,
      scopeKind: "company", status: "running", startedAt: new Date() });
    await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId, kind: "ask_user_questions",
      payload: { version: 1, supersedeOnUserComment: true, questions: [{ id: "scope", prompt: "Which scope?",
        selectionMode: "single", required: true, allowOther: false, options: [{ id: "first", label: "First" }] }] } });
    const result = await collide(f, f.patch({
      title: "New draft", comment: "Use the first draft", commentKvLabels: { draft: "first" }, resume: true,
    }), { comment: true });
    expect(result).toMatchObject({ status: 200, attempts: 2 });
    expect((await f.issue()).title).toBe("New draft");
    const comments = await f.comments();
    expect(comments).toMatchObject([{ body: "Use the first draft" }]);
    expect(result.events.filter(action => action === "issue.thread_interaction_expired")).toHaveLength(1);
    await expect.poll(f.wakes, { timeout: 5_000 }).toMatchObject([{
      agentId: f.agentId, reason: "issue_commented", payload: { commentId: comments[0]!.id },
    }]);
  }, 20_000);

  it("commits the review comment and its decision together", async () => {
    const f = await seed("in_review", true);
    const result = await collide(f, f.approve());
    expect(result).toMatchObject({ status: 201, attempts: 2 });
    expect(await f.comments()).toMatchObject([{ body: "## Review: APPROVED" }]);
    expect(await f.decisions()).toMatchObject([{ outcome: "approved" }]);
    expect((await f.issue()).status).toBe("done");
    expect(result.events.filter(action => action === "issue.inbox_archived")).toHaveLength(1);
  }, 20_000);

  it("respects a stricter review policy committed by the other writer", async () => {
    const f = await seed("in_review");
    const result = await collide(f, f.patch({ status: "done" }), {
      between: sql`update issues set review_policy = 'not_creator' where id = ${f.issueId}`,
    });
    expect(result).toMatchObject({ status: 403, attempts: 1, events: [] });
    expect((await f.issue()).status).toBe("in_review");
    expect(await f.updates()).toHaveLength(0);
  }, 20_000);

  it("rechecks permission to approve by comment under the issue lock", async () => {
    const f = await seed("in_review", true);
    const result = await collide(f, f.approve(), {
      between: sql`update issues set review_policy = 'not_creator' where id = ${f.issueId}`,
    });
    expect(result).toMatchObject({ status: 403, attempts: 1, events: [] });
    expect(await f.comments()).toHaveLength(0);
    expect(await f.decisions()).toHaveLength(0);
  }, 20_000);

  it("does not approve a replacement review with a stale comment", async () => {
    const f = await seed("in_review", true);
    const result = await collide(f, f.approve(), {
      between: sql`update issues set execution_state = jsonb_set(execution_state, '{currentStageAttemptId}', to_jsonb(gen_random_uuid())) where id = ${f.issueId}`,
    });
    expect(result).toMatchObject({ status: 409, attempts: 1, events: [] });
    expect(await f.comments()).toHaveLength(0);
    expect(await f.decisions()).toHaveLength(0);
    expect((await f.issue()).status).toBe("in_review");
  }, 20_000);

  it("gives up after three victims without saving or publishing anything", async () => {
    const f = await seed("in_progress");
    const result = await collide(f, f.patch({ status: "done", comment: "Finished", commentKvLabels: { draft: "first" } }), { losses: 3 });
    expect(result).toMatchObject({ status: 500, attempts: 3, events: [] });
    expect((await f.issue()).status).toBe("in_progress");
    expect(await f.comments()).toHaveLength(0);
    expect(await f.updates()).toHaveLength(0);
    expect(await f.wakes()).toHaveLength(0);
  }, 20_000);

  it("does not retry a serialization failure", async () => {
    const f = await seed("done");
    const result = await collide(f, f.patch({ status: "in_review" }), { serializationFailure: true });
    expect(result).toMatchObject({ status: 500, attempts: 1, events: [] });
    expect((await f.issue()).status).toBe("done");
  }, 20_000);
});
