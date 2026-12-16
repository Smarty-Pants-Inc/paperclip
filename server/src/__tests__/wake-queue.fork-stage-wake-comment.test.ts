// test-budget:allow-standalone-db: fork-only caught RED; the owning wake-queue suites are upstream files that fork cases may not extend
// Fork-only: a person's comment merges into a review stage's wake or its queued run. The merged wake must still be
// the stage's request: a comment only adds its ids. Every wake, run and release goes through the production routes,
// heartbeat and wake queue on embedded Postgres, with real local processes as the agents' turns; the task drain only
// holds new runs from starting until the case releases them.
import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express, { type Request } from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, projects,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { startTaskDrain, stopTaskDrain } from "../services/task-admission.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";

// The one pause in the claim of a queued run that the interleaving case needs: the claim has read the run and not yet
// written it. The real check still runs after the pause. Armed by one case only; every other call passes straight through.
const claimPause = vi.hoisted(() => ({ once: null as null | (() => Promise<void>) }));
vi.mock("../services/queued-interaction-response.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/queued-interaction-response.js")>();
  return {
    ...actual,
    isVerifiedDependencyInteractionResponse: async (...args: Parameters<typeof actual.isVerifiedDependencyInteractionResponse>) => {
      const pause = claimPause.once;
      claimPause.once = null;
      if (pause) await pause();
      return actual.isVerifiedDependencyInteractionResponse(...args);
    },
  };
});

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a comment that joins a waiting review stage wake", () => {
  let fixtureDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const boardUser = "stage-wake-board-user";

  beforeAll(async () => {
    fixtureDb = await startEmbeddedPostgresTestDatabase("stage-wake-comment-");
    db = createDb(fixtureDb.connectionString);
    heartbeat = heartbeatService(db);
    await db.insert(authUsers).values({ id: boardUser, name: "Board", email: "board@example.test",
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterEach(async () => {
    stopTaskDrain();
    await heartbeat.drainActiveRunExecutions();
  });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await fixtureDb?.cleanup(); });

  function app(actor: Request["actor"]) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = actor; next(); });
    server.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1], {}));
    server.use(errorHandler);
    return server;
  }

  async function task(reviewerTurn?: string) {
    const companyId = randomUUID(), projectId = randomUUID();
    const prefix = `S${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`;
    await db.insert(companies).values({ id: companyId, name: "Stage wake", issuePrefix: prefix,
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: boardUser });
    await db.insert(projects).values({ id: projectId, companyId, name: "Reviewed work" });
    const idle = { command: process.execPath, args: ["-e", ""], cwd: process.cwd() };
    const [worker] = await db.insert(agents).values({ companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: idle }).returning();
    const [reviewer] = await db.insert(agents).values({ companyId, name: "Reviewer", role: "qa", status: "idle",
      adapterType: "process", adapterConfig: reviewerTurn ? { ...idle, args: ["-e", reviewerTurn] } : idle }).returning();
    await db.insert(companyMemberships).values([
      { companyId, principalId: boardUser, principalType: "user", status: "active", membershipRole: "owner" },
      { companyId, principalId: worker!.id, principalType: "agent", status: "active", membershipRole: "member" },
      { companyId, principalId: reviewer!.id, principalType: "agent", status: "active", membershipRole: "member" },
    ]);
    const [issue] = await db.insert(issues).values({ companyId, projectId, title: "Reviewed task", status: "in_progress",
      assigneeAgentId: worker!.id, issueNumber: 1, identifier: `${prefix}-1` }).returning();
    const board = { type: "board", userId: boardUser, companyIds: [companyId], isInstanceAdmin: true,
      source: "local_implicit" } as Request["actor"];
    return { companyId, issueId: issue!.id, worker: worker!, reviewer: reviewer!, board, stageId: randomUUID() };
  }
  type Task = Awaited<ReturnType<typeof task>>;

  const toReview = async (t: Task) => {
    const handed = await request(app(t.board)).patch(`/api/issues/${t.issueId}`).send({ status: "in_review",
      executionPolicy: { stages: [{ id: t.stageId, type: "review", participants: [{ type: "agent", agentId: t.reviewer.id }] }] } });
    expect(handed.status, JSON.stringify(handed.body)).toBe(200);
  };
  /** The reviewer's wakes for this task's review stage. */
  const stageWakes = async (t: Task) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.reviewer.id))))
    .filter(wake => wake.reason === "execution_review_requested" && (wake.payload as Record<string, unknown> | null)?.issueId === t.issueId);
  const comment = async (t: Task, body: string) => {
    const posted = await request(app(t.board)).post(`/api/issues/${t.issueId}/comments`).send({ body });
    expect(posted.status, JSON.stringify(posted.body)).toBeLessThan(300);
    return posted.body.id as string;
  };
  const forTheStage = (t: Task) => expect.objectContaining({ wakeReason: "execution_review_requested",
    executionStage: expect.objectContaining({ stageId: t.stageId }) });

  it("keeps a queued review run the stage's when a person's comment joins it, so a reviewer who ends silent is asked again", async () => {
    const t = await task();
    // The stage's run is queued and held; a person comments before it starts, and the comment joins that run.
    startTaskDrain();
    await toReview(t);
    // The route queues the stage's wake after it answers.
    await vi.waitFor(async () => expect((await stageWakes(t)).map(wake => wake.status)).toEqual(["queued"]), { timeout: 10_000 });
    const [stage] = await stageWakes(t);
    const commentId = await comment(t, "Please also check the totals.");
    await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.contextSnapshot)).toEqual([commentId]), { timeout: 10_000 });

    // The review run starts with the comment; the reviewer ends without a comment or a verdict.
    stopTaskDrain();
    await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.reviewer.id);
    await vi.waitFor(async () => expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.status)
      .toBe("succeeded"), { timeout: 20_000 });
    await heartbeat.drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, stage!.runId!));
    // It was the stage's review run, so the reviewer is held to comment and asked again; the run carried the comment.
    expect(run).toMatchObject({ status: "succeeded", issueCommentStatus: "retry_queued" });
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.reviewer.id)))
      .filter(wake => wake.reason === "missing_issue_comment")).toHaveLength(1);
    expect(run!.contextSnapshot).toEqual(forTheStage(t));
    expect(queuedCommentIdsFromRunContext(run!.contextSnapshot)).toEqual([commentId]);
  }, 60_000);

  it("delivers a person's comment that joined the queued review run when the same edit adds an open blocker", async () => {
    const t = await task();
    const [company] = await db.select({ prefix: companies.issuePrefix }).from(companies).where(eq(companies.id, t.companyId));
    const [blocker] = await db.insert(issues).values({ companyId: t.companyId, title: "Import the ledger", status: "todo",
      issueNumber: 2, identifier: `${company!.prefix}-2` }).returning();
    startTaskDrain();
    await toReview(t);
    await vi.waitFor(async () => expect((await stageWakes(t)).map(wake => wake.status)).toEqual(["queued"]), { timeout: 10_000 });
    const [stage] = await stageWakes(t);
    // One edit by the person: the task now waits on an open blocker, with a comment for the reviewer.
    const edited = await request(app(t.board)).patch(`/api/issues/${t.issueId}`)
      .send({ blockedByIssueIds: [blocker!.id], comment: "The ledger import has to land first; meanwhile, are the totals right?" });
    expect(edited.status, JSON.stringify(edited.body)).toBe(200);
    const [posted] = await db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.contextSnapshot)).toEqual([posted!.id]), { timeout: 10_000 });

    stopTaskDrain();
    await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.reviewer.id);
    await vi.waitFor(async () => expect(["queued", "running"]).not.toContain((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.status), { timeout: 20_000 });
    await heartbeat.drainActiveRunExecutions();
    // The comment reaches the reviewer, as a reply: the blocker still holds the review itself.
    const delivered = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, t.reviewer.id)))
      .filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(posted!.id));
    expect(delivered.map(run => run.status)).toEqual(["succeeded"]);
    expect(delivered[0]!.contextSnapshot).toMatchObject({ wakeReason: "issue_commented", source: "issue.comment",
      dependencyBlockedInteraction: true });
    // The reply carries no review request, so it cannot settle the stage while the blocker is open.
    expect(delivered[0]!.contextSnapshot).not.toHaveProperty("executionStage");
    const [after] = await db.select({ executionState: issues.executionState }).from(issues).where(eq(issues.id, t.issueId));
    expect(after!.executionState).toMatchObject({ status: "pending", currentStageId: t.stageId });

    // When the blocker is done, the reviewer is woken for the task again.
    const resolved = await request(app(t.board)).patch(`/api/issues/${blocker!.id}`).send({ status: "done" });
    expect(resolved.status, JSON.stringify(resolved.body)).toBe(200);
    await vi.waitFor(async () => expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.reviewer.id)))
      .filter(wake => wake.reason === "issue_blockers_resolved")).toHaveLength(1), { timeout: 10_000 });
  }, 60_000);

  it("delivers a person's comment that joined the queued review run while the task is paused", async () => {
    const t = await task();
    startTaskDrain();
    await toReview(t);
    await vi.waitFor(async () => expect((await stageWakes(t)).map(wake => wake.status)).toEqual(["queued"]), { timeout: 10_000 });
    const [stage] = await stageWakes(t);
    const commentId = await comment(t, "Before you pick this up: are the totals right?");
    await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.contextSnapshot)).toEqual([commentId]), { timeout: 10_000 });
    // The person pauses the task before the review run starts.
    await issueTreeControlService(db).createHold(t.companyId, t.issueId, { mode: "pause",
      actor: { actorType: "user", actorId: boardUser, userId: boardUser } });

    stopTaskDrain();
    await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.reviewer.id);
    await vi.waitFor(async () => expect(["queued", "running"]).not.toContain((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.status), { timeout: 20_000 });
    await heartbeat.drainActiveRunExecutions();
    // A person's comment is answered while the task is paused, as a reply.
    const delivered = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, t.reviewer.id)))
      .filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(commentId));
    expect(delivered.map(run => run.status)).toEqual(["succeeded"]);
    expect(delivered[0]!.contextSnapshot).toMatchObject({ wakeReason: "issue_commented", source: "issue.comment" });
    expect(delivered[0]!.contextSnapshot).not.toHaveProperty("executionStage");
    const [after] = await db.select({ executionState: issues.executionState }).from(issues).where(eq(issues.id, t.issueId));
    expect(after!.executionState).toMatchObject({ status: "pending", currentStageId: t.stageId });
  }, 60_000);

  it("keeps a second comment that joins the queued review run while the claim answers the first as a reply", async () => {
    const t = await task();
    const [company] = await db.select({ prefix: companies.issuePrefix }).from(companies).where(eq(companies.id, t.companyId));
    const [blocker] = await db.insert(issues).values({ companyId: t.companyId, title: "Import the ledger", status: "todo",
      issueNumber: 2, identifier: `${company!.prefix}-2` }).returning();
    startTaskDrain();
    await toReview(t);
    await vi.waitFor(async () => expect((await stageWakes(t)).map(wake => wake.status)).toEqual(["queued"]), { timeout: 10_000 });
    const [stage] = await stageWakes(t);
    const runContext = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.contextSnapshot;
    const edited = await request(app(t.board)).patch(`/api/issues/${t.issueId}`)
      .send({ blockedByIssueIds: [blocker!.id], comment: "The ledger import has to land first; meanwhile, are the totals right?" });
    expect(edited.status, JSON.stringify(edited.body)).toBe(200);
    const [first] = await db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext(await runContext())).toEqual([first!.id]), { timeout: 10_000 });

    // The claim has read the run holding the first comment and not yet written it as a reply; a second comment joins the run.
    let secondId = "";
    claimPause.once = async () => {
      secondId = await comment(t, "And is the rounding in the totals right?");
      await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext(await runContext())).toContain(secondId), { timeout: 10_000 });
    };
    stopTaskDrain();
    await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.reviewer.id);
    await vi.waitFor(async () => expect(["queued", "running"]).not.toContain((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.status), { timeout: 20_000 });
    await heartbeat.drainActiveRunExecutions();
    expect(claimPause.once, "the claim reached its pause").toBeNull();
    // Both comments reach the reviewer, in the reply.
    const delivered = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, t.reviewer.id)))
      .filter(run => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(secondId));
    expect(delivered.map(run => run.status)).toEqual(["succeeded"]);
    expect(queuedCommentIdsFromRunContext(delivered[0]!.contextSnapshot)).toEqual(expect.arrayContaining([first!.id, secondId]));
    expect(delivered[0]!.contextSnapshot).not.toHaveProperty("executionStage");
  }, 60_000);

  it("does not answer the joined comment again when a blocker is added during a silent review turn", async () => {
    // The reviewer's turn stays live until the case opens the gate, then ends without a comment or a verdict.
    const gate = join(mkdtempSync(join(tmpdir(), "stage-wake-gate-")), "open");
    const t = await task(`const gate = ${JSON.stringify(gate)}; const wait = setInterval(() => { if (require("node:fs").existsSync(gate)) clearInterval(wait); }, 50);`);
    const [company] = await db.select({ prefix: companies.issuePrefix }).from(companies).where(eq(companies.id, t.companyId));
    const [blocker] = await db.insert(issues).values({ companyId: t.companyId, title: "Import the ledger", status: "todo",
      issueNumber: 2, identifier: `${company!.prefix}-2` }).returning();
    startTaskDrain();
    await toReview(t);
    await vi.waitFor(async () => expect((await stageWakes(t)).map(wake => wake.status)).toEqual(["queued"]), { timeout: 10_000 });
    const [stage] = await stageWakes(t);
    const commentId = await comment(t, "Please also check the totals.");
    await vi.waitFor(async () => expect(queuedCommentIdsFromRunContext((await db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.contextSnapshot)).toEqual([commentId]), { timeout: 10_000 });
    stopTaskDrain();
    await heartbeat.resumeQueuedRunsForAgent(t.companyId, t.reviewer.id);
    await vi.waitFor(async () => expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.status)
      .toBe("running"), { timeout: 20_000 });
    // A blocker is added while the review turn is live, then the turn ends silent.
    const blocked = await request(app(t.board)).patch(`/api/issues/${t.issueId}`).send({ blockedByIssueIds: [blocker!.id] });
    expect(blocked.status, JSON.stringify(blocked.body)).toBe(200);
    writeFileSync(gate, "open");
    await vi.waitFor(async () => expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, stage!.runId!)))[0]?.status)
      .toBe("succeeded"), { timeout: 20_000 });
    await heartbeat.drainActiveRunExecutions();
    // The silent review is asked again; with the blocker open that retry waits for the blocker.
    await vi.waitFor(async () => expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.reviewer.id)))
      .filter(wake => wake.reason === "missing_issue_comment")).toHaveLength(1), { timeout: 10_000 });
    await vi.waitFor(async () => expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, t.reviewer.id)))
      .filter(run => ["queued", "running"].includes(run.status))).toEqual([]), { timeout: 20_000 });
    await heartbeat.drainActiveRunExecutions();
    // No run answers the comment again: no new input arrived.
    const answers = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, t.reviewer.id)))
      .filter(run => run.id !== stage!.runId && (run.contextSnapshot as Record<string, unknown>).wakeReason === "issue_commented");
    expect(answers.map(run => run.id)).toEqual([]);
    expect(existsSync(gate)).toBe(true);
  }, 90_000);
});
