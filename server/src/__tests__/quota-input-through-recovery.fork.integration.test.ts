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
import { documentService } from "../services/documents.js";
import { documentAnnotationService } from "../services/document-annotations.js";
import { recoveryService } from "../services/recovery/service.js";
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
      // The real stranded-task escalation, for a release that blocks the task; it wakes no one here.
      recovery: recoveryService(db, { enqueueWakeup: async () => null }),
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

  const questionOf = (run: Run) => (run.contextSnapshot as { annotationCommentId?: string } | null)?.annotationCommentId ?? null;
  /** A's question on a document annotation (the real reaction route), the input of the task's run, now running. */
  async function questionRunning(f: Fixture) {
    const { document } = await documentService(db).upsertIssueDocument({ issueId: f.task.id, key: "plan", title: "Plan",
      format: "markdown", body: "Alpha selected text omega" });
    const thread = await documentAnnotationService(db).createThread(f.task.id, "plan", {
      baseRevisionId: document.latestRevisionId, baseRevisionNumber: document.latestRevisionNumber,
      selector: { quote: { exact: "selected text", prefix: "Alpha ", suffix: " omega" },
        position: { normalizedStart: 6, normalizedEnd: 19, markdownStart: 6, markdownEnd: 19 } },
      body: "Review selected text",
    } as never, { actorType: "agent", agentId: f.agentId, actorId: f.agentId } as never);
    const annotationCommentId = thread.comments[0]!.id;
    const path = `/api/issues/${f.task.id}/documents/plan/annotations/${thread.id}/comments/${annotationCommentId}/reactions/question`;
    const asked = await request(f.app).put(path).set("x-user", f.userA);
    expect(asked.status, JSON.stringify(asked.body)).toBe(200);
    let run: Run | undefined;
    for (const until = Date.now() + 15_000; !run && Date.now() < until; await new Promise(resolve => setImmediate(resolve))) {
      run = (await live(f)).find(candidate => questionOf(candidate) === annotationCommentId);
    }
    expect(run, "No admitted run for the question").toBeDefined();
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    return { run: run!, path, annotationCommentId };
  }
  const savedStoppedInput = async (f: Fixture) => (await db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.companyId, f.companyId))).filter(wake => (wake.idempotencyKey ?? "").startsWith("stopped-pre-provider-input:"));
  /** Finish every queued turn in order, releasing each, so each saved wake gets its turn. */
  async function finishEveryTurn(f: Fixture, skip: string) {
    for (let turn = 0; turn < 6; turn++) {
      const next = (await live(f)).find(run => run.id !== skip);
      if (!next) break;
      await finishAndRelease(f, next);
    }
  }

  describe("a saved stopped person's input, rechecked when its turn comes", () => {
    /** A's question run, B's comment saved behind it, the run stopped before provider work, and B's wake promoted. */
    async function questionSavedBehindB(f: Fixture) {
      const question = await questionRunning(f);
      const fromB = await comment(f, f.userB, "B asks");
      await stopBeforeProviderWork(question.run, false, { grantId: randomUUID(), resetReported: false, category: "quota_exhausted",
        episodeRunId: question.run.id });
      expect((await release(f, question.run.id)).outcome?.kind).toBe("promoted");
      const saved = await savedStoppedInput(f);
      expect(saved.map(wake => [wake.requestedByActorId, (wake.payload as Record<string, unknown>).annotationCommentId]))
        .toEqual([[f.userA, question.annotationCommentId]]);
      return { ...question, fromB };
    }

    it("drops a question the person withdrew while the saved turn waited", async () => {
      const f = await seed();
      const q = await questionSavedBehindB(f);
      const withdrawn = await request(f.app).delete(q.path).set("x-user", f.userA);
      expect(withdrawn.status, JSON.stringify(withdrawn.body)).toBe(200);
      await finishEveryTurn(f, q.run.id);
      const later = (await runs(f)).filter(run => run.id !== q.run.id);
      const summary = JSON.stringify({ runs: later.map(run => ({ id: run.id, input: inputOf(run), question: questionOf(run) })),
        saved: (await savedStoppedInput(f)).map(wake => ({ status: wake.status, error: wake.error })) });
      expect(later.filter(run => questionOf(run) === q.annotationCommentId), summary).toEqual([]);
      for (const run of later) {
        const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.agentId, runId: run.id,
          contextSnapshot: run.contextSnapshot ?? {}, issueSummary: f.task });
        expect(JSON.stringify(payload?.annotationDeltas ?? []), summary).not.toContain(q.annotationCommentId);
      }
      expect((await savedStoppedInput(f)).filter(wake => wake.status === "deferred_issue_execution"), summary).toEqual([]);
      // B's comment still gets its one turn.
      expect(later.filter(run => inputOf(run).includes(q.fromB)), summary).toHaveLength(1);
    });

    it("still gives a question that is still asked its one later turn", async () => {
      const f = await seed();
      const q = await questionSavedBehindB(f);
      await finishEveryTurn(f, q.run.id);
      const later = (await runs(f)).filter(run => run.id !== q.run.id);
      const asking = later.filter(run => questionOf(run) === q.annotationCommentId);
      expect(asking, JSON.stringify(later.map(run => ({ id: run.id, question: questionOf(run) })))).toHaveLength(1);
      const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.agentId, runId: asking[0]!.id,
        contextSnapshot: asking[0]!.contextSnapshot ?? {}, issueSummary: f.task });
      expect(payload?.annotationDeltas).toEqual([expect.objectContaining({ id: q.annotationCommentId,
        reaction: { name: "question", author: { type: "user", id: f.userA } } })]);
    });

    it("drops a comment the person deleted while the saved turn waited", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
      const fromB = await comment(f, f.userB, "B asks");
      await stopBeforeProviderWork(first!, false, { grantId: randomUUID(), resetReported: false, category: "quota_exhausted",
        episodeRunId: first!.id });
      expect((await release(f, first!.id)).outcome?.kind).toBe("promoted");
      expect((await savedStoppedInput(f)).map(wake => wakeInput(wake))).toEqual([[asked]]);
      const deleted = await request(f.app).delete(`/api/issues/${f.task.id}/comments/${asked}`).set("x-user", f.userA);
      expect(deleted.status, JSON.stringify(deleted.body)).toBe(200);
      await finishEveryTurn(f, first!.id);
      const later = (await runs(f)).filter(run => run.id !== first!.id);
      const summary = JSON.stringify(later.map(run => ({ id: run.id, input: inputOf(run) })));
      expect(later.filter(run => inputOf(run).includes(asked)), summary).toEqual([]);
      expect(later.filter(run => inputOf(run).includes(fromB)), summary).toHaveLength(1);
      expect((await savedStoppedInput(f)).filter(wake => wake.status === "deferred_issue_execution"), summary).toEqual([]);
    });
  });

  describe("repeated stops before provider work", () => {
    it("saves each stopped person's input by this path at most once, however often the runs are stopped", async () => {
      const f = await seed();
      const fromA = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
      const fromB = await comment(f, f.userB, "B asks");
      // Stop every run the task starts, before provider work, six times.
      const outcomes: Array<string | undefined> = [];
      let current: Run | undefined = first!;
      for (let stop = 0; stop < 6 && current; stop++) {
        await stopBeforeProviderWork(current, false, { grantId: randomUUID(), resetReported: false, category: "quota_exhausted",
          episodeRunId: current.id });
        outcomes.push((await release(f, current.id)).outcome?.kind);
        current = (await live(f))[0];
      }
      const saved = await savedStoppedInput(f);
      const all = await runs(f);
      const summary = JSON.stringify({ outcomes, saved: saved.map(wake => ({ by: wake.requestedByActorId, status: wake.status,
        input: wakeInput(wake) })), runs: all.map(run => ({ id: run.id, status: run.status, input: inputOf(run) })) });
      // Each person's comment is saved by this path at most once.
      expect(saved.filter(wake => wakeInput(wake).includes(fromA)).length, summary).toBeLessThanOrEqual(1);
      expect(saved.filter(wake => wakeInput(wake).includes(fromB)).length, summary).toBeLessThanOrEqual(1);
      await expectOnePersonPerEnvelope(f);
      // Nothing duplicated: no comment waits in two places, and none is both waiting and in a live run.
      const waiting = saved.filter(wake => wake.status === "deferred_issue_execution").flatMap(wakeInput);
      const liveInput = (await live(f)).flatMap(inputOf);
      expect(new Set([...waiting, ...liveInput]).size, summary).toBe(waiting.length + liveInput.length);
      // Finite: the stops end in the base outcome (the task's own recovery, then a blocked task), with no run left to start.
      expect(outcomes, summary).toEqual(["promoted", "promoted", "promoted", "queued_recovery", "blocked"]);
      expect(await live(f), summary).toEqual([]);
      // Each comment had its own later turn: A's once through its saved wake, B's through its saved wake and recovery.
      const later = all.filter(run => run.id !== first!.id);
      expect(later.filter(run => inputOf(run).includes(fromA)), summary).toHaveLength(1);
      expect(later.filter(run => inputOf(run).includes(fromB)).length, summary).toBeGreaterThanOrEqual(1);
    });
  });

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

    it("gives B a separate turn after a temporary rate-limit wait even without the setting", async () => {
      const f = await seed(false);
      await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await stopBeforeProviderWork(first!, false, { grantId: randomUUID(), resetReported: true, category: "rate_limited" });
      const released = await release(f, first!.id);
      expect(released.outcome?.kind).toBe("queued_recovery");
      const other = await comment(f, f.userB, "B asks");
      const [recovery, ...rest] = await live(f);
      expect(rest).toEqual([]);
      // The blank retry still works for A. B's words wait for B's access.
      expect(inputOf(recovery!)).toEqual([]);
      await finishAndRelease(f, recovery!);
      const [own, ...extra] = await live(f);
      expect(extra).toEqual([]);
      expect(own!.responsibleUserId).toBe(f.userB);
      expect(inputOf(own!)).toEqual([other]);
      expect(await authors(f, own!)).toEqual([f.userB]);
      await finishAndRelease(f, own!);
      expect(await live(f)).toEqual([]);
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

    it("keeps a quota-stopped person's comment for a later turn when another person's saved comment is promoted at release", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
      const later = await comment(f, f.userB, "B asks");
      const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${later}`));
      expect(saved!.status).toBe("deferred_issue_execution");
      await stopBeforeProviderWork(first!, false, { grantId: randomUUID(), resetReported: false, category: "quota_exhausted",
        episodeRunId: first!.id });

      const released = await release(f, first!.id);
      expect(released.outcome?.kind).toBe("promoted");
      // B's saved comment wins the release and gets its own turn. Let every later queued turn finish so any
      // deferred wake for A can be promoted, then check where both people's comments ended up.
      for (let turn = 0; turn < 4; turn++) {
        const next = (await live(f)).find((run) => run.id !== first!.id);
        if (!next) break;
        await finishAndRelease(f, next);
      }

      const afterFirst = (await runs(f)).filter((run) => run.id !== first!.id);
      const rowSummary = JSON.stringify(afterFirst.map((run) => ({ id: run.id, input: inputOf(run) })));
      const carriesB = afterFirst.filter((run) => inputOf(run).includes(later));
      const carriesA = afterFirst.filter((run) => inputOf(run).includes(asked));
      expect(carriesB, rowSummary).toHaveLength(1);
      expect(carriesA.map((run) => run.id), `A's stopped comment is not carried into any later run: ${rowSummary}`)
        .toHaveLength(1);
      expect(carriesA[0]!.id, rowSummary).not.toBe(carriesB[0]!.id);
      expect(afterFirst.findIndex((run) => run.id === carriesA[0]!.id), rowSummary)
        .toBeGreaterThan(afterFirst.findIndex((run) => run.id === carriesB[0]!.id));
      expect(afterFirst.filter((run) => inputOf(run).includes(asked) && inputOf(run).includes(later)), rowSummary).toEqual([]);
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

    it("keeps a stopped person's comment in exactly one run when they press Retry before their saved turn runs", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
      const later = await comment(f, f.userB, "B asks");
      await stopBeforeProviderWork(first!, false, { grantId: randomUUID(), resetReported: false, category: "quota_exhausted",
        episodeRunId: first!.id });
      // B's saved comment wins the release; A's stopped comment is saved as A's own wake behind it.
      expect((await release(f, first!.id)).outcome?.kind).toBe("promoted");
      const savedForA = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
        .filter(wake => wake.status === "deferred_issue_execution" && wakeInput(wake).includes(asked));
      expect(savedForA.map(wake => wake.requestedByActorId)).toEqual([f.userA]);
      // Before that saved turn runs, A presses Retry on the stopped run, and again on the run the board now shows.
      const res = await retry(f, f.userA, first!.id);
      const shown = (res.body as { observedRunId?: string }).observedRunId;
      const again = shown && shown !== first!.id ? await retry(f, f.userA, shown) : null;
      const retryStatus = [res.status, (res.body as { accepted?: boolean }).accepted,
        again?.status ?? null, (again?.body as { accepted?: boolean } | undefined)?.accepted ?? null];
      // Let every queued turn finish so each saved wake gets its turn.
      for (let turn = 0; turn < 6; turn++) {
        const next = (await live(f))[0];
        if (!next) break;
        await finishAndRelease(f, next);
      }
      await expectOnePersonPerEnvelope(f);
      const laterRuns = (await runs(f)).filter(run => run.id !== first!.id);
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
      const rowSummary = JSON.stringify({ retryStatus, runs: laterRuns.map(run => ({ id: run.id, status: run.status, input: inputOf(run) })),
        wakes: wakes.map(wake => ({ id: wake.id, status: wake.status, by: wake.requestedByActorId, input: wakeInput(wake) })) });
      // A's comment is held in exactly one place: one later run, and no saved wake still waiting with it.
      expect(laterRuns.filter(run => inputOf(run).includes(asked)).map(run => run.id), rowSummary).toHaveLength(1);
      expect(wakes.filter(wake => wake.status === "deferred_issue_execution" && wakeInput(wake).includes(asked)), rowSummary).toEqual([]);
      expect(laterRuns.filter(run => inputOf(run).includes(later)).map(run => run.id), rowSummary).toHaveLength(1);
    });

    it("saves the stopped person's comment once when two releases of the stopped run race", async () => {
      const f = await seed();
      const asked = await comment(f, f.userA, "A asks");
      const [first] = await live(f);
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
      await comment(f, f.userB, "B asks");
      await comment(f, f.userC, "C asks");
      await stopBeforeProviderWork(first!, false, { grantId: randomUUID(), resetReported: false, category: "quota_exhausted",
        episodeRunId: first!.id });
      // Two releases of the same stopped run at once, with two other people's saved comments that either could promote.
      const outcomes = await Promise.all([release(f, first!.id), release(f, first!.id)]);
      const saved = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
        .filter(wake => (wake.idempotencyKey ?? "").startsWith("stopped-pre-provider-input:"));
      const summary = JSON.stringify({ outcomes: outcomes.map(o => o.outcome?.kind), saved: saved.map(wake => ({ id: wake.id, input: wakeInput(wake) })) });
      expect(outcomes.filter(o => o.outcome?.kind === "promoted"), summary).toHaveLength(1);
      expect(saved.map(wake => wakeInput(wake)), summary).toEqual([[asked]]);
      expect(await live(f), summary).toHaveLength(1);
      await expectOnePersonPerEnvelope(f);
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
