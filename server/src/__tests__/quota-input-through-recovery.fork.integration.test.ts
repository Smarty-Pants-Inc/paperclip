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
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import {
  FAILED_BEFORE_PROVIDER_TURN_KEY, FAILED_BEFORE_PROVIDER_TURN_SCHEMA, NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE, STARTUP_REFUSED_SESSION_CAUSE,
} from "../services/native-runtime/failed-before-provider-turn.js";

// A person's comment on an opted-in Gemini task whose run stopped before any provider work. The next run made for the
// task, by the generic release recovery or by the person's task Retry after a native startup refusal, must carry that
// undelivered comment as its own input, whatever the quota or account state is by then, so another person's later
// comment stays separate. A run that already did provider work, or a comment a run already delivered, is not carried
// again. Real PostgreSQL, the real board comment and Retry routes and the real wake-queue release. Run admission is
// closed, so an admitted run stays queued (no provider work).
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a person's input through recovery and Retry before provider work", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("quota-input-through-recovery-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  async function seed(optedIn = true) {
    const companyId = randomUUID(), agentId = randomUUID(), fallbackId = randomUUID();
    const userA = `user-a-${randomUUID()}`, userB = `user-b-${randomUUID()}`, userC = `user-c-${randomUUID()}`;
    await db.insert(companies).values({ id: companyId, name: "Recovery", issuePrefix: `V${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userA });
    for (const userId of [userA, userB, userC]) {
      await db.insert(authUsers).values({ id: userId, name: userId, email: `${userId}@example.test`, emailVerified: true,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "admin" });
    }
    await db.insert(agents).values({ id: fallbackId, companyId, name: "Fallback", status: "idle" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Gemini", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "gemini-4-neon-high" },
      runtimeConfig: optedIn ? { quotaFallbackAgentId: fallbackId } : {} });
    const [task] = await db.insert(issues).values({ companyId, title: "Recover input", status: "in_progress", assigneeAgentId: agentId,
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
    return { companyId, agentId, fallbackId, userA, userB, userC, task: task!, app };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;
  type Run = typeof heartbeatRuns.$inferSelect;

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
  const live = async (f: Fixture) => (await runs(f)).filter(run => run.status === "queued");
  const inputOf = (run: Run) => (run.contextSnapshot as { wakeCommentIds?: string[] } | null)?.wakeCommentIds ?? [];
  /** Every run and every saved wake on an opted-in agent holds at most one person's input. */
  async function expectOnePersonPerEnvelope(f: Fixture) {
    const ids = [...new Set([...(await runs(f)).flatMap(inputOf),
      ...(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).flatMap(wake => wakeInput(wake))])];
    const byId = new Map((await db.select({ id: issueComments.id, author: issueComments.authorUserId }).from(issueComments)
      .where(eq(issueComments.companyId, f.companyId))).map(row => [row.id, row.author]));
    const mixed: string[] = [];
    for (const run of await runs(f)) {
      const people = new Set(inputOf(run).map(id => byId.get(id)));
      if (people.size > 1) mixed.push(`run ${run.id} ${run.status}: ${[...people].join(",")}`);
    }
    for (const wake of await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))) {
      const people = new Set(wakeInput(wake).map(id => byId.get(id)));
      if (people.size > 1) mixed.push(`wake ${wake.id} ${wake.status}: ${[...people].join(",")}`);
    }
    expect(ids.length).toBeGreaterThan(0);
    expect(mixed).toEqual([]);
  }
  function wakeInput(wake: typeof agentWakeupRequests.$inferSelect) {
    const payload = (wake.payload ?? {}) as { commentId?: string; _paperclipWakeContext?: { wakeCommentIds?: string[] } };
    return [...new Set([...(payload._paperclipWakeContext?.wakeCommentIds ?? []), ...(payload.commentId ? [payload.commentId] : [])])];
  }
  async function authors(f: Fixture, run: Run) {
    const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.agentId, runId: run.id,
      contextSnapshot: run.contextSnapshot ?? {}, issueSummary: f.task });
    return (payload?.comments ?? []).map(entry => (entry.author as { id: string }).id);
  }
  function release(f: Fixture, runId: string) {
    const prep = createHeartbeatRunPreparation(db), state = createHeartbeatRunState(db);
    return createWakeQueue(db, {
      resolveResponsibleUserId: (input: Parameters<WakeQueueDeps["resolveResponsibleUserId"]>[0]) => prep.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }),
      getRoutineEnv: (input: Parameters<WakeQueueDeps["getRoutineEnv"]>[0]) => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveSessionBeforeForWakeup: async (input: Parameters<WakeQueueDeps["resolveSessionBeforeForWakeup"]>[0]) => state.resolveSessionBeforeForWakeup(
        (await db.select().from(agents).where(eq(agents.id, input.agentId)))[0]!, input.taskKey),
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue,
        shouldQueueFollowupForRunningIssueWake },
    } as never).releaseIssueExecution({ companyId: f.companyId, runId, now: new Date() });
  }
  async function finishAndRelease(f: Fixture, run: Run) {
    const now = new Date();
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: now, finishedAt: now }).where(eq(heartbeatRuns.id, run.id));
    if (run.wakeupRequestId) {
      await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: now }).where(eq(agentWakeupRequests.id, run.wakeupRequestId));
    }
    return release(f, run.id);
  }
  /** What the quota wait writes when it stops a run before dispatch; a crash then skips its scheduled retry. */
  async function stopBeforeProviderWork(run: Run, providerWorkStarted: boolean,
    wait: Record<string, unknown> = { grantId: randomUUID(), resetReported: true, category: "quota_exhausted" }) {
    const now = new Date();
    await db.update(heartbeatRuns).set({ status: "cancelled", startedAt: now, finishedAt: now, errorCode: "provider_limit_wait",
      error: "Antigravity quota exhausted before dispatch.",
      resultJson: { executionRecovery: { kind: "ai_connection_wait", providerWorkStarted },
        // The reported reset is known, so the wait was never parked: no saved predecessor input is recovered later.
        providerLimitWait: wait } })
      .where(eq(heartbeatRuns.id, run.id));
    if (run.wakeupRequestId) {
      await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: now }).where(eq(agentWakeupRequests.id, run.wakeupRequestId));
    }
  }

  describe("generic release recovery", () => {
    it("carries the person's undelivered comment into the recovery run, and keeps another person's comment apart", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await stopBeforeProviderWork(first!, false);
      const released = await release(f, first!.id);
      expect(released.outcome?.kind).toBe("queued_recovery");
      const [recovery] = await live(f);
      expect(recovery!.retryOfRunId).toBe(first!.id);
      expect(inputOf(recovery!)).toEqual([asked]);
      expect(await authors(f, recovery!)).toEqual([f.userA]);

      const other = await comment(f, f.userB, "B asks");
      const [again] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, recovery!.id));
      expect(inputOf(again!)).toEqual([asked]);
      const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${other}`));
      expect(saved!.status).toBe("deferred_issue_execution");
    });

    it("gives two other people's saved comments their own turns after the first run ends", async () => {
      const f = await seed();
      await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      const fromB = await comment(f, f.userB, "B asks");
      const fromC = await comment(f, f.userC, "C asks");
      await finishAndRelease(f, first!);
      await expectOnePersonPerEnvelope(f);
      const [second, ...rest] = await live(f);
      expect(rest).toEqual([]);
      expect(inputOf(second!)).toEqual([fromB]);
      await finishAndRelease(f, second!);
      await expectOnePersonPerEnvelope(f);
      const [third] = await live(f);
      expect(inputOf(third!)).toEqual([fromC]);
    });

    it("does not replay a comment after provider work started", async () => {
      const f = await seed();
      await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await stopBeforeProviderWork(first!, true);
      await release(f, first!.id);
      expect((await live(f)).flatMap(inputOf)).toEqual([]);
    });

    it("does not replay a comment a run already delivered", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [delivered] = await live(f);
      const started = new Date(Date.now() + 1_000);
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: started, finishedAt: started })
        .where(eq(heartbeatRuns.id, delivered!.id));
      // A later run of the same input stops before provider work.
      const [repeat] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.task.id,
        status: "queued", invocationSource: "automation", triggerDetail: "system", responsibleUserId: f.userA,
        contextSnapshot: delivered!.contextSnapshot }).returning();
      await db.update(issues).set({ executionRunId: repeat!.id }).where(eq(issues.id, f.task.id));
      await stopBeforeProviderWork(repeat!, false);
      const released = await release(f, repeat!.id);
      expect(released.outcome?.kind).toBe("queued_recovery");
      const [recovery] = await live(f);
      expect(inputOf(recovery!)).not.toContain(asked);
    });

    it("leaves an agent without the setting as before after a temporary rate-limit wait", async () => {
      const f = await seed(false);
      await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await stopBeforeProviderWork(first!, false, { grantId: randomUUID(), resetReported: true, category: "rate_limited" });
      const released = await release(f, first!.id);
      expect(released.outcome?.kind).toBe("queued_recovery");
      const other = await comment(f, f.userB, "B asks");
      const [recovery, ...rest] = await live(f);
      expect(rest).toEqual([]);
      // As on the base: the blank recovery takes B's comment alone, never A's with it.
      expect(inputOf(recovery!)).toEqual([other]);
    });

    it("keeps the one-person rule on a carried recovery after the setting is cleared", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      // An opted-in Gemini quota episode: the quota wait recorded its own run as the episode.
      await stopBeforeProviderWork(first!, false, { grantId: randomUUID(), resetReported: false, category: "quota_exhausted",
        episodeRunId: first!.id });
      await db.update(agents).set({ runtimeConfig: {} }).where(eq(agents.id, f.agentId));
      const released = await release(f, first!.id);
      expect(released.outcome?.kind).toBe("queued_recovery");
      const [recovery] = await live(f);
      expect(inputOf(recovery!)).toEqual([asked]);
      const other = await comment(f, f.userB, "B asks");
      const [again] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, recovery!.id));
      expect(inputOf(again!)).toEqual([asked]);
      const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${other}`));
      expect(saved!.status).toBe("deferred_issue_execution");
    });
  });

  describe("task Retry after a native startup refusal", () => {
    /** The run the comment started is refused by the provider as its session opens, with the recorded before-turn proof. */
    async function refusedAtStartup(f: Fixture, run: Run) {
      const now = new Date();
      await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", runtimeModeResolvedAt: now, nativeIssueId: f.task.id,
        startedAt: now, finishedAt: now, errorCode: "native_provider_usage_limit", error: "Gemini quota exhausted",
        runnerProfileJson: { [FAILED_BEFORE_PROVIDER_TURN_KEY]: { schema: FAILED_BEFORE_PROVIDER_TURN_SCHEMA,
          cause: NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE, technicalCause: STARTUP_REFUSED_SESSION_CAUSE,
          proof: { source: "runner_ledger", noProviderTurn: true, provenAt: now.toISOString() } } } })
        .where(eq(heartbeatRuns.id, run.id));
      if (run.wakeupRequestId) {
        await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: now }).where(eq(agentWakeupRequests.id, run.wakeupRequestId));
      }
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null, status: "blocked" }).where(eq(issues.id, f.task.id));
    }
    const retry = (f: Fixture, userId: string, observedRunId: string) => request(f.app).post(`/api/issues/${f.task.id}/retry`)
      .set("x-user", userId).send({ idempotencyKey: randomUUID(), observedRunId });

    /** A's run started, a comment arrived behind it, then the quota wait stopped it before provider work, with no retry scheduled. */
    async function quotaStoppedWithSavedComment(f: Fixture, laterAuthor: string) {
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
      const later = await comment(f, laterAuthor, "Later comment");
      const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${later}`));
      expect(saved!.status).toBe("deferred_issue_execution");
      await stopBeforeProviderWork(first!, false, { grantId: randomUUID(), resetReported: false, category: "quota_exhausted",
        episodeRunId: first!.id });
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null, status: "blocked" }).where(eq(issues.id, f.task.id));
      return { asked, later, first: first!, savedId: saved!.id };
    }

    it("keeps another person's saved comment out of the Retry that carries a quota-stopped person's input", async () => {
      const f = await seed();
      const s = await quotaStoppedWithSavedComment(f, f.userB);
      const res = await retry(f, f.userA, s.first.id);
      expect(res.status, JSON.stringify(res.body)).toBe(202);
      const [next, ...rest] = await live(f);
      expect(rest).toEqual([]);
      expect(inputOf(next!)).toEqual([s.asked]);
      expect(await authors(f, next!)).toEqual([f.userA]);
      expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, s.savedId)))[0]!.status)
        .toBe("deferred_issue_execution");
      // B's comment then gets its own turn, once.
      await finishAndRelease(f, next!);
      const [own, ...others] = await live(f);
      expect(others).toEqual([]);
      expect(inputOf(own!)).toEqual([s.later]);
      const carrying = (await runs(f)).filter(run => inputOf(run).includes(s.later));
      expect(carrying.map(run => run.id)).toEqual([own!.id]);
    });

    it("keeps the Retry person's follow-up out of another person's saved wake while the Retry runs", async () => {
      const f = await seed();
      const s = await quotaStoppedWithSavedComment(f, f.userB);
      const res = await retry(f, f.userA, s.first.id);
      expect(res.status, JSON.stringify(res.body)).toBe(202);
      const [next, ...rest] = await live(f);
      expect(rest).toEqual([]);
      expect(inputOf(next!)).toEqual([s.asked]);
      // The Retry run has started and sealed its first turn; A sends a follow-up.
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, next!.id));
      const followUp = await comment(f, f.userA, "A follows up");
      await expectOnePersonPerEnvelope(f);
      // Each saved comment then gets exactly one turn, each turn one person's.
      let current = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next!.id)))[0]!;
      for (let turn = 0; turn < 4; turn++) {
        await finishAndRelease(f, current);
        await expectOnePersonPerEnvelope(f);
        const [queued, ...others] = await live(f);
        expect(others).toEqual([]);
        if (!queued) break;
        current = queued;
      }
      // Each comment is in exactly one run that finished (the quota-stopped run delivered nothing).
      const finished = (await runs(f)).filter(run => run.status === "succeeded");
      for (const [name, id] of [["A", s.asked], ["B", s.later], ["A2", followUp]] as const) {
        expect(finished.filter(run => inputOf(run).includes(id)).length, `${name}: ${JSON.stringify((await runs(f)).map(run => [run.status, inputOf(run)]))}`).toBe(1);
      }
    });

    it("control: an agent without the setting still joins a follow-up into the saved wake, as before", async () => {
      const f = await seed(false);
      await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
      const fromB = await comment(f, f.userB, "B asks");
      const followUp = await comment(f, f.userA, "A follows up");
      const saved = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution")))).map(wakeInput);
      expect(saved).toEqual([[fromB, followUp]]);
    });

    it("still joins the same person's saved comment into their Retry", async () => {
      const f = await seed();
      const s = await quotaStoppedWithSavedComment(f, f.userA);
      const res = await retry(f, f.userA, s.first.id);
      expect(res.status, JSON.stringify(res.body)).toBe(202);
      const [next, ...rest] = await live(f);
      expect(rest).toEqual([]);
      expect(inputOf(next!)).toEqual([s.asked, s.later]);
    });

    it("carries the person's undelivered comment into the Retry run, and keeps another person's comment apart", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await refusedAtStartup(f, first!);
      const res = await retry(f, f.userA, first!.id);
      expect(res.status, JSON.stringify(res.body)).toBe(202);
      const [next] = await live(f);
      expect(next, JSON.stringify(await runs(f))).toBeDefined();
      expect(inputOf(next!)).toEqual([asked]);
      expect(await authors(f, next!)).toEqual([f.userA]);

      const other = await comment(f, f.userB, "B asks");
      const [again] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next!.id));
      expect(inputOf(again!)).toEqual([asked]);
      const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${other}`));
      expect(saved!.status).toBe("deferred_issue_execution");
    });

    it("keeps two other people's saved comments apart when one of them presses Retry", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      const fromB = await comment(f, f.userB, "B asks");
      const fromC = await comment(f, f.userC, "C asks");
      expect(inputOf(first!)).toEqual([asked]);
      await refusedAtStartup(f, first!);
      const res = await retry(f, f.userB, first!.id);
      expect(res.status, JSON.stringify(res.body)).toBe(202);
      await expectOnePersonPerEnvelope(f);
      const [next, ...rest] = await live(f);
      expect(rest).toEqual([]);
      expect(inputOf(next!)).toEqual([fromB]);
      // C's comment then gets its own turn, once.
      await finishAndRelease(f, next!);
      await expectOnePersonPerEnvelope(f);
      const [own, ...others] = await live(f);
      expect(others).toEqual([]);
      expect(inputOf(own!)).toEqual([fromC]);
      expect((await runs(f)).filter(run => inputOf(run).includes(fromC)).map(run => run.id)).toEqual([own!.id]);
    });

    it("keeps another person's saved comment out of a run that sends someone else's queued message", async () => {
      const f = await seed();
      await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      const fromB = await comment(f, f.userB, "B asks");
      const fromC = await comment(f, f.userC, "C asks");
      // A's run ended (an ordinary failed run), and the task waits; B's and C's comments are saved.
      const ended = new Date();
      await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "legacy", startedAt: ended, finishedAt: ended,
        errorCode: "adapter_failed", error: "failed" }).where(eq(heartbeatRuns.id, first!.id));
      await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: ended }).where(eq(agentWakeupRequests.id, first!.wakeupRequestId!));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null, status: "blocked" }).where(eq(issues.id, f.task.id));
      // C presses Send on the queue the board shows (the queued-comments interrupt route); its head is B's saved message.
      const queue = await request(f.app).get(`/api/issues/${f.task.id}/queued-comments`).set("x-user", f.userC);
      expect(queue.status, JSON.stringify(queue.body)).toBe(200);
      const sent = await request(f.app).post(`/api/issues/${f.task.id}/queued-comments/interrupt`).set("x-user", f.userC)
        .send({ queueId: queue.body.queueId, revision: queue.body.revision });
      expect([200, 202], JSON.stringify(sent.body)).toContain(sent.status);
      for (const until = Date.now() + 15_000; Date.now() < until && !(await live(f)).length;) await new Promise(resolve => setTimeout(resolve, 50));
      await expectOnePersonPerEnvelope(f);
      const [next, ...rest] = await live(f);
      expect(rest).toEqual([]);
      // The run sends B's message alone; C's own saved comment keeps its own turn, once.
      expect(inputOf(next!)).toEqual([fromB]);
      await finishAndRelease(f, next!);
      await expectOnePersonPerEnvelope(f);
      const [own, ...others] = await live(f);
      expect(others).toEqual([]);
      expect(inputOf(own!)).toEqual([fromC]);
      expect((await runs(f)).filter(run => inputOf(run).includes(fromC)).map(run => run.id)).toEqual([own!.id]);
    });

    it("does not carry one person's comment into another person's Retry", async () => {
      const f = await seed();
      await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await refusedAtStartup(f, first!);
      const res = await retry(f, f.userB, first!.id);
      expect(res.status, JSON.stringify(res.body)).toBe(202);
      const [next] = await live(f);
      expect(next!.responsibleUserId).toBe(f.userB);
      expect(inputOf(next!)).toEqual([]);
    });

    it("does not replay a comment when the refused run has no before-turn proof", async () => {
      const f = await seed();
      await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await refusedAtStartup(f, first!);
      await db.update(heartbeatRuns).set({ runnerProfileJson: {} }).where(eq(heartbeatRuns.id, first!.id));
      const res = await retry(f, f.userA, first!.id);
      expect(res.status, JSON.stringify(res.body)).toBe(202);
      const [next] = await live(f);
      expect(inputOf(next!)).toEqual([]);
    });
  });
});
