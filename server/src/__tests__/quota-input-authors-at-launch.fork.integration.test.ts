import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";
import { buildPaperclipWakePayload, filterZombieCoalesceTarget } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";

type WakeQueueDeps = Parameters<typeof createWakeQueue>[1];
import { claimFirstTurnQueuedInput } from "../services/native-runtime/first-turn-queued-input.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";

// Two people comment on a Google Antigravity agent's task before its run starts. With the quota fallback opted in, the
// run's first wake payload must carry one person's text only: the second person's comment is delivered on its own
// turn, once, after the first. The same person's two comments still join one turn, and an agent without the fallback
// setting keeps joining both. Real PostgreSQL, the real board comment route and the real wake-queue release. Run
// admission is closed, so an admitted run stays queued (no provider work).
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("two people's comments before an opted-in Gemini task's first turn", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("quota-input-authors-at-launch-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  async function seed(optedIn: boolean) {
    const companyId = randomUUID(), agentId = randomUUID(), fallbackId = randomUUID();
    const userA = `user-a-${randomUUID()}`, userB = `user-b-${randomUUID()}`;
    await db.insert(companies).values({ id: companyId, name: "Rotation", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userA });
    for (const userId of [userA, userB]) {
      await db.insert(authUsers).values({ id: userId, name: userId, email: `${userId}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "admin" });
    }
    await db.insert(agents).values({ id: fallbackId, companyId, name: "Fallback", status: "idle" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Gemini", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "gemini-4-neon-high" },
      runtimeConfig: optedIn ? { quotaFallbackAgentId: fallbackId } : {} });
    const [task] = await db.insert(issues).values({ companyId, title: "Two people", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userA }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: req.get("x-user") ?? userA, companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "admin", status: "active" }], isInstanceAdmin: false, source: "session" } as Express.Request["actor"];
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    return { companyId, agentId, userA, userB, task: task!, app };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  /** POST a comment as `userId` and wait until the route's wake for it is admitted (run, saved or coalesced). */
  async function comment(f: Fixture, userId: string, body: string) {
    const res = await request(f.app).post(`/api/issues/${f.task.id}/comments`).set("x-user", userId).send({ body });
    expect(res.status, JSON.stringify(res.body)).toBe(201);
    const commentId = res.body.id as string;
    for (const until = Date.now() + 15_000; Date.now() < until;) {
      const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        sql`(${agentWakeupRequests.payload}->>'commentId' = ${commentId} or ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds' ? ${commentId})`));
      if (wake && (wake.runId || wake.status !== "queued")) return commentId;
      await new Promise(resolve => setImmediate(resolve));
    }
    throw new Error(`No admitted wake for comment ${commentId}`);
  }

  const runs = (f: Fixture) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))
    .orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
  /** The authors of the comments in the run's first wake payload, in payload order. */
  async function openingAuthors(f: Fixture, run: typeof heartbeatRuns.$inferSelect) {
    const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.agentId, runId: run.id,
      contextSnapshot: run.contextSnapshot ?? {}, issueSummary: f.task });
    return (payload?.comments ?? []).map(entry => (entry.author as { id: string }).id);
  }
  /** End the run as a completed turn and run the wake queue's own release, which promotes the next saved wake. */
  async function finish(f: Fixture, run: typeof heartbeatRuns.$inferSelect) {
    const prep = createHeartbeatRunPreparation(db), state = createHeartbeatRunState(db);
    const queue = createWakeQueue(db, {
      resolveResponsibleUserId: (input: Parameters<WakeQueueDeps["resolveResponsibleUserId"]>[0]) => prep.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }),
      getRoutineEnv: (input: Parameters<WakeQueueDeps["getRoutineEnv"]>[0]) => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveSessionBeforeForWakeup: async (input: Parameters<WakeQueueDeps["resolveSessionBeforeForWakeup"]>[0]) => state.resolveSessionBeforeForWakeup(
        (await db.select().from(agents).where(eq(agents.id, input.agentId)))[0]!, input.taskKey),
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue,
        shouldQueueFollowupForRunningIssueWake },
    } as never);
    const now = new Date();
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: now, finishedAt: now }).where(eq(heartbeatRuns.id, run.id));
    if (run.wakeupRequestId) {
      await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: now }).where(eq(agentWakeupRequests.id, run.wakeupRequestId));
    }
    return queue.releaseIssueExecution({ companyId: f.companyId, runId: run.id, now });
  }

  it("delivers the second person's comment on its own turn, once, after the first person's", async () => {
    const f = await seed(true);
    const first = await comment(f, f.userB, "B asks first");
    const second = await comment(f, f.userA, "A asks second");
    const [opening, ...rest] = await runs(f);
    expect(rest).toEqual([]);
    expect(await openingAuthors(f, opening!)).toEqual([f.userB]);
    expect((opening!.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds).toEqual([first]);

    await finish(f, opening!);
    const next = (await runs(f)).filter(run => run.id !== opening!.id);
    expect(next).toHaveLength(1);
    expect(next[0]!.agentId).toBe(f.agentId);
    expect(await openingAuthors(f, next[0]!)).toEqual([f.userA]);
    expect((next[0]!.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds).toEqual([second]);

    // Each comment reaches exactly one run.
    const all = await runs(f);
    const carrying = (id: string) => all.filter(run => ((run.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds ?? []).includes(id));
    expect(carrying(first).map(run => run.id)).toEqual([opening!.id]);
    expect(carrying(second).map(run => run.id)).toEqual([next[0]!.id]);
  });

  it("keeps three people's comments on three turns, in order, when the saved two are released", async () => {
    const f = await seed(true);
    const userC = `user-c-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userC, name: userC, email: `${userC}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: userC, status: "active",
      membershipRole: "admin" });
    await comment(f, f.userB, "B asks first");
    await comment(f, f.userA, "A asks second");
    await comment(f, userC, "C asks third");
    const seen: string[][] = [];
    for (let turn = 0; turn < 3; turn++) {
      const live = (await runs(f)).filter(run => run.status === "queued");
      expect(live).toHaveLength(1);
      seen.push(await openingAuthors(f, live[0]!));
      await finish(f, live[0]!);
    }
    expect(seen).toEqual([[f.userB], [f.userA], [userC]]);
    expect((await runs(f)).filter(run => run.status === "queued")).toEqual([]);
  });

  /** Start the queued run natively, as the runner does before it seals its first turn. */
  async function start(f: Fixture, run: typeof heartbeatRuns.$inferSelect) {
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", runtimeModeResolvedAt: new Date(),
      nativeIssueId: f.task.id, startedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
    return { companyId: f.companyId, runId: run.id, agentId: f.agentId, issueId: f.task.id };
  }

  it("keeps the second person's comment out of the first turn when it arrives after the run started", async () => {
    const f = await seed(true);
    await comment(f, f.userB, "B asks first");
    const [opening] = await runs(f);
    const binding = await start(f, opening!);
    const second = await comment(f, f.userA, "A asks second");
    const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${second}`));
    expect(saved!.status).toBe("deferred_issue_execution");
    // The runner's first-turn seal must not append A's text to B's opening.
    expect(await claimFirstTurnQueuedInput(db, binding)).toBeNull();
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, saved!.id)))[0]!.status)
      .toBe("deferred_issue_execution");

    await db.update(heartbeatRuns).set({ runtimeMode: "legacy", nativeIssueId: null }).where(eq(heartbeatRuns.id, opening!.id));
    await finish(f, (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, opening!.id)))[0]!);
    const next = (await runs(f)).filter(run => run.id !== opening!.id);
    expect(next).toHaveLength(1);
    expect(await openingAuthors(f, next[0]!)).toEqual([f.userA]);
  });

  it("still joins the same person's two comments into one first turn", async () => {
    const f = await seed(true);
    const first = await comment(f, f.userA, "A asks first");
    const second = await comment(f, f.userA, "A adds more");
    const [opening, ...rest] = await runs(f);
    expect(rest).toEqual([]);
    expect(await openingAuthors(f, opening!)).toEqual([f.userA, f.userA]);
    expect((opening!.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds).toEqual([first, second]);
  });

  it("still lets the same person's later comment join the started run's first turn", async () => {
    const f = await seed(true);
    await comment(f, f.userA, "A asks first");
    const [opening] = await runs(f);
    const binding = await start(f, opening!);
    await comment(f, f.userA, "A adds more");
    expect(await claimFirstTurnQueuedInput(db, binding)).toContain("A adds more");
  });

  it("leaves an agent without the fallback setting joining both people's comments, as before", async () => {
    const f = await seed(false);
    const first = await comment(f, f.userB, "B asks first");
    const second = await comment(f, f.userA, "A asks second");
    const [opening, ...rest] = await runs(f);
    expect(rest).toEqual([]);
    expect((opening!.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds).toEqual([first, second]);
    expect(await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, f.task.id))).toHaveLength(2);
  });
});
