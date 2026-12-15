import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { deliverConversationComments } from "../agent-conversations.js";
import { createAgentLifecycle, createAgentLifecycleEffects } from "../agent-lifecycle.js";
import { AGENT_LIFECYCLE_STOP_REASON } from "../governance-pause-stop.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";
import { promoteDeferredWorkIntents } from "../work-intent-outbox.js";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { applyAgentPolicyHoldsInTransaction } from "../../modules/agent-lifecycle/index.js";
import { createLifecycleStore } from "../../modules/agent-lifecycle/adapters/postgres.js";
import { errorHandler } from "../../middleware/index.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { companyService } from "../companies.js";

// An Agent Chat: the person sends ORIGINAL, whose run is queued, and pauses
// the agent before that run starts. A dispatch pass that had already found the agent invokable reads the
// agent again in claimQueuedRun, finds it paused and cancels the run itself ("Cancelled because the agent
// is not invokable: paused"), before the Pause route's own stop. Nothing handed ORIGINAL back, so after
// Resume it was never answered. The Pause is put into that window by holding the chat's task row: the pass
// then waits in claimQueuedRun's first locked read (the queued input recheck), after its own agent check.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a queued chat run that claimQueuedRun cancels because a Pause landed first", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let lifecycle: ReturnType<typeof createAgentLifecycle>;
  const effects = createAgentLifecycleEffects();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pause-claim-handback-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    lifecycle = createAgentLifecycle(db, { cancelWorkForScope: scope => heartbeat.cancelBudgetScopeWork(scope) });
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Chat owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [chat] = await db.insert(issues).values({ id: issueId, companyId, title: "Agent chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
      responsibleUserId: userId }).returning();
    // ORIGINAL through the chat route's own delivery; run admission is closed, so its run stays queued.
    const [original] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "reply with ORIGINAL", clientRequestId: randomUUID() }).returning();
    expect(await deliverConversationComments(db, chat!, heartbeat.wakeup)).toBe("delivered");
    return { companyId, agentId, issueId, userId, chat: chat!, originalId: original!.id };
  }
  type Chat = Awaited<ReturnType<typeof seed>>;

  const carries = (context: unknown, commentId: string) =>
    queuedCommentIdsFromWakePayload({ _paperclipWakeContext: context }).includes(commentId)
    || ((context as { wakeCommentIds?: unknown[] } | null)?.wakeCommentIds ?? []).includes(commentId);
  async function liveRunsCarrying(f: Chat, commentId: string) {
    return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
      .filter(run => run.status !== "cancelled" && carries(run.contextSnapshot, commentId));
  }
  /** Live wakes that carry the comment and are not yet bound to a run: each would start another run. */
  async function unboundWakesCarrying(f: Chat, commentId: string) {
    return (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).filter(wake =>
      !["cancelled", "skipped", "completed", "failed", "coalesced"].includes(wake.status) && !wake.runId
      && (queuedCommentIdsFromWakePayload(wake.payload).includes(commentId) || (wake.payload as { commentId?: string } | null)?.commentId === commentId));
  }
  async function handBacks(f: Chat) {
    return db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.idempotencyKey} like 'continuous-unanswered:%'`));
  }
  async function firstRun(f: Chat) {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))
      .orderBy(heartbeatRuns.createdAt).limit(1);
    return run!;
  }
  async function report(label: string, f: Chat, nextId?: string) {
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)).orderBy(heartbeatRuns.createdAt);
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    const name = (ids: unknown) => (Array.isArray(ids) ? ids : []).map(id => id === f.originalId ? "ORIGINAL" : id === nextId ? "NEXT" : String(id).slice(0, 8));
    console.info(label, JSON.stringify({
      runs: runs.map(run => ({ id: run.id.slice(0, 8), status: run.status, error: run.error, wakeReason: (run.contextSnapshot as { wakeReason?: string } | null)?.wakeReason,
        retryOf: (run.contextSnapshot as { retryOfRunId?: string } | null)?.retryOfRunId?.slice(0, 8) ?? null,
        pauseStop: (run.resultJson as { pauseStop?: unknown } | null)?.pauseStop ?? null,
        comments: name((run.contextSnapshot as { wakeCommentIds?: unknown } | null)?.wakeCommentIds) })),
      wakes: wakes.map(wake => ({ id: wake.id.slice(0, 8), status: wake.status, reason: wake.reason, key: wake.idempotencyKey?.slice(0, 22),
        runId: wake.runId?.slice(0, 8) ?? null, comments: name(queuedCommentIdsFromWakePayload(wake.payload)) })),
    }));
  }

  /** Waits (polling, 10 ms apart) until another session waits on a row lock. */
  async function untilLockWait() {
    for (let tries = 0; tries < 1_000; tries += 1) {
      const [row] = await db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock' and pid <> pg_backend_pid()`);
      if (Number(row?.waiting) > 0) return;
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    throw new Error("the dispatch pass never waited on the held task row");
  }
  /** A dispatch pass for the agent, with `between` run after the pass's own agent check and before claimQueuedRun
   * reads the agent again: the chat's task row is held, so the pass waits in the claim's queued input recheck. */
  async function dispatchWith(f: Chat, between: () => Promise<void>) {
    let release!: () => void, held!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<void>(resolve => { held = resolve; });
    const holder = db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
      held();
      await released;
    });
    await holding;
    resetProcessRunAdmissionForTests();
    try {
      const pass = heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await untilLockWait();
      await between();
      release();
      await holder;
      await pass;
    } finally {
      release();
      closeProcessRunAdmission();
    }
  }

  /** A person's Pause: the lifecycle's pause (holds `manual`, the cause recorded). */
  const pausePerson = (f: Chat) => lifecycle.pauseAgent(f.agentId).then(() => undefined);
  /** The lifecycle worker's steps for one pending operation, after its host step: claim, no plugins, complete. */
  async function completeLifecycle(f: Chat) {
    const store = createLifecycleStore(db, effects), owner = randomUUID();
    const claimed = await store.claim(f.agentId, owner, new Date());
    expect(claimed).not.toBeNull();
    expect(await store.setRequiredPlugins(claimed!, owner, [])).toBe(true);
    expect(await store.completeHost((await store.get(f.agentId))!, owner)).toBe(true);
    expect(await store.change(f.agentId, "complete", { owner })).not.toBeNull();
  }
  /** After the claim's cancel: the Pause route's own stop, then the lifecycle's host stop, and the pause completes. */
  async function finishPause(f: Chat) {
    await heartbeat.cancelActiveForAgent(f.agentId);
    await heartbeat.agentInvocationStopBlocker([f.agentId], AGENT_LIFECYCLE_STOP_REASON, { preservePauseDeferred: true });
    await completeLifecycle(f);
  }
  /** Resume: the lifecycle resumes and completes; then what readiness, stranded recovery and the saved-receipt
   * worker do (passes 30 s apart). `sweepFirst`: stranded recovery runs before the ready step, as when it wakes
   * on the agent's status change first. */
  async function resume(f: Chat, options: { sweepFirst?: boolean; lifecycle?: boolean; retryFirst?: boolean } = {}) {
    if (options.lifecycle !== false) {
      await lifecycle.resumeAgent(f.agentId);
      await completeLifecycle(f);
    }
    expect((await db.select({ status: agents.status }).from(agents).where(eq(agents.id, f.agentId)))[0]?.status).toBe("idle");
    if (options.sweepFirst) await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    // The bounded transient retry that stranded recovery schedules for a cancelled run (scheduleRecoveryRetry).
    if (options.retryFirst) await heartbeat.scheduleBoundedRetry((await firstRun(f)).id);
    await db.transaction(tx => promoteDeferredWorkIntents(tx, { companyId: f.companyId, trigger: "pause_lifted" }));
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await heartbeat.resumeAgentPauseTurnStops(f.companyId, f.agentId);
    for (let pass = 0; pass < 3; pass += 1) {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
  }
  async function sendNext(f: Chat) {
    const [next] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "reply with NEXT", clientRequestId: randomUUID() }).returning();
    return next!.id;
  }
  const GATE_CANCEL = "Cancelled because the agent is not invokable: paused";

  it("answers ORIGINAL exactly once after the claim's own cancel, with NEXT sent while paused", async () => {
    const f = await seed();
    await dispatchWith(f, () => pausePerson(f));
    expect(await firstRun(f)).toMatchObject({ status: "cancelled", error: GATE_CANCEL });
    await finishPause(f);
    await report("paused:", f);
    const nextId = await sendNext(f);
    expect(await deliverConversationComments(db, f.chat, heartbeat.wakeup)).toBe("deferred");
    await resume(f);
    await report("resumed:", f, nextId);
    const original = await liveRunsCarrying(f, f.originalId);
    expect(original).toHaveLength(1);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
    expect(carries(original[0]!.contextSnapshot, nextId)).toBe(false);
    // NEXT keeps its own single path, behind ORIGINAL's run.
    expect((await liveRunsCarrying(f, nextId)).length + (await unboundWakesCarrying(f, nextId)).length).toBe(1);
  }, 60_000);

  // Stranded recovery wakes on the agent's status change, so it can run before the ready step.
  it("answers ORIGINAL exactly once when stranded recovery runs before the ready step, with NEXT after Resume", async () => {
    const f = await seed();
    await dispatchWith(f, () => pausePerson(f));
    expect(await firstRun(f)).toMatchObject({ status: "cancelled", error: GATE_CANCEL });
    await finishPause(f);
    await resume(f, { sweepFirst: true });
    const nextId = await sendNext(f);
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await report("resumed, then NEXT:", f, nextId);
    expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
  }, 60_000);

  // As recorded on a live stack: a transient_failure_retry of the cancelled run, queued at Resume before the ready step.
  it("answers ORIGINAL exactly once when a transient_failure_retry of the cancelled run is also scheduled", async () => {
    const f = await seed();
    await dispatchWith(f, () => pausePerson(f));
    expect(await firstRun(f)).toMatchObject({ status: "cancelled", error: GATE_CANCEL });
    await finishPause(f);
    await resume(f, { retryFirst: true });
    const nextId = await sendNext(f);
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await report("resumed with a retry, then NEXT:", f, nextId);
    expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
  }, 60_000);

  // The other order: the Pause route's own stop reaches the queued run first, and the
  // same transient_failure_retry of the stopped run is scheduled at Resume.
  it("answers ORIGINAL exactly once when the Pause route's own stop came first and a retry is also scheduled", async () => {
    const f = await seed();
    await pausePerson(f);
    await finishPause(f);
    expect(await firstRun(f)).toMatchObject({ status: "cancelled", error: "Cancelled due to agent pause" });
    await resume(f, { retryFirst: true });
    const nextId = await sendNext(f);
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await report("route stop, resumed with a retry, then NEXT:", f, nextId);
    expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
  }, 60_000);

  /** The Resume, committed with the claim's cancel of the chat's first run (a trigger on the run's cancel write). */
  async function resumeAtCancel(f: Chat) {
    await db.execute(sql.raw(`create or replace function pause_claim_resume_at_cancel() returns trigger language plpgsql as $$
      begin
        update agents set status = 'idle', lifecycle_state = 'ready', lifecycle_holds = '[]'::jsonb, pause_reason = null,
          paused_at = null, lifecycle_operation = coalesce(lifecycle_operation, '{}'::jsonb) - 'pauseCause'
        where id = new.agent_id;
        return new;
      end $$`));
    await db.execute(sql.raw(`create trigger pause_claim_resume_at_cancel after update of status on heartbeat_runs
      for each row when (old.status = 'queued' and new.status = 'cancelled' and new.id = '${(await firstRun(f)).id}')
      execute function pause_claim_resume_at_cancel()`));
  }

  // The Resume commits with the cancel (a trigger on the run's cancel write), so the agent is no longer paused
  // when the release hook decides on the hand-back. Only what the claim saw when it cancelled can prove the Pause.
  it("answers ORIGINAL exactly once when the Resume lands before the hand-back is decided", async () => {
    const f = await seed();
    await resumeAtCancel(f);
    try {
      await dispatchWith(f, () => pausePerson(f));
    } finally {
      await db.execute(sql.raw("drop trigger if exists pause_claim_resume_at_cancel on heartbeat_runs"));
    }
    expect(await firstRun(f)).toMatchObject({ status: "cancelled", error: GATE_CANCEL });
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]).toMatchObject({ status: "idle", lifecycleHolds: [] });
    await resume(f, { lifecycle: false });
    const nextId = await sendNext(f);
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await report("resumed at the cancel, then NEXT:", f, nextId);
    expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
  }, 60_000);

  // A fast Resume: stranded recovery reaches the cancelled run while the release hook is still writing the Pause's
  // hand-back. The Resume commits with the claim's cancel (as above), so recovery does not stand down for the Pause,
  // and the receipt's insert is held uncommitted (a test trigger waits on a lock the test holds) until recovery's
  // retry waits on the task row the hand-back holds. The hand-back commits first; ORIGINAL keeps one owner.
  it("keeps ORIGINAL one owner when stranded recovery starts while the Pause's hand-back is still uncommitted", async () => {
    const f = await seed();
    await resumeAtCancel(f);
    await db.execute(sql.raw(`create or replace function pause_handback_hold_insert() returns trigger language plpgsql as $$
      begin perform pg_advisory_xact_lock_shared(52183); return new; end $$`));
    await db.execute(sql.raw(`create trigger pause_handback_hold_insert after insert on agent_wakeup_requests
      for each row when (new.idempotency_key = 'continuous-unanswered:${(await firstRun(f)).id}')
      execute function pause_handback_hold_insert()`));
    let release!: () => void, held!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<void>(resolve => { held = resolve; });
    const holder = db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(52183)`);
      held();
      await released;
    });
    await holding;
    try {
      const pass = dispatchWith(f, () => pausePerson(f));
      await untilWaitingOn(["advisory"]);
      expect(await handBacks(f)).toEqual([]);
      const recovery = heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      await untilWaitingOn(["transactionid", "tuple"]);
      release();
      await holder;
      await pass;
      await recovery;
    } finally {
      release();
      await db.execute(sql.raw("drop trigger if exists pause_claim_resume_at_cancel on heartbeat_runs"));
      await db.execute(sql.raw("drop trigger if exists pause_handback_hold_insert on agent_wakeup_requests"));
    }
    await report("recovery during the uncommitted hand-back:", f);
    expect(await firstRun(f)).toMatchObject({ status: "cancelled", error: GATE_CANCEL });
    // The receipt is ORIGINAL's one path (the agent is already resumed, so its release may have started it); no
    // retry of the cancelled run carries ORIGINAL as well.
    expect(await handBacks(f)).toHaveLength(1);
    expect((await liveRunsCarrying(f, f.originalId)).length + (await unboundWakesCarrying(f, f.originalId)).length).toBe(1);
    await resume(f, { lifecycle: false });
    await report("recovery during the uncommitted hand-back, resumed:", f);
    expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
  }, 60_000);

  // The Pause and the Resume both land before the claim reads the agent again. The lifecycle is still pausing, so
  // the agent is paused with no holds left: only the pause's recorded cause says a person paused it.
  it("answers ORIGINAL exactly once when the Pause and the Resume both land before the claim reads the agent", async () => {
    const f = await seed();
    await dispatchWith(f, async () => {
      await pausePerson(f);
      await lifecycle.resumeAgent(f.agentId);
    });
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0])
      .toMatchObject({ status: "paused", lifecycleState: "pausing", lifecycleHolds: [] });
    expect(await firstRun(f)).toMatchObject({ status: "cancelled", error: GATE_CANCEL });
    await finishPause(f);
    // With no holds left, the completed pause resumes; the resume then completes.
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]?.lifecycleState).toBe("resuming");
    await completeLifecycle(f);
    await resume(f, { lifecycle: false });
    const nextId = await sendNext(f);
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await report("paused and resumed before the claim, then NEXT:", f, nextId);
    expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
  }, 60_000);

  /** The task Pause's routes (routes/issue-tree-control.ts), as the board person who owns the chat. */
  function taskPauseRoutes(f: Chat) {
    const app = express().use(express.json()).use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId: f.userId, companyIds: [f.companyId],
        source: "session", isInstanceAdmin: false };
      next();
    }).use("/api", issueTreeControlRoutes(db)).use(errorHandler);
    return {
      apply: async () => {
        const created = await request(app).post(`/api/issues/${f.issueId}/tree-holds`).send({ mode: "pause" });
        expect(created.status).toBe(201);
        return created.body.hold.id as string;
      },
      release: async (holdId: string) => expect((await request(app)
        .post(`/api/issues/${f.issueId}/tree-holds/${holdId}/release`).send({})).status).toBe(200),
    };
  }

  /** Waits (polling, 10 ms apart) until `sessions` other sessions wait on locks of the given kinds. */
  async function untilWaitingOn(kinds: string[], sessions = 1) {
    for (let tries = 0; tries < 1_000; tries += 1) {
      const [row] = await db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock' and wait_event in (${sql.join(kinds.map(kind => sql`${kind}`), sql`, `)}) and pid <> pg_backend_pid()`);
      if (Number(row?.waiting) >= sessions) return;
      await new Promise(resolve => setTimeout(resolve, 10));
    }
    throw new Error(`no session waited on ${kinds.join(", ")}`);
  }

  /** The agents routes (routes/agents.ts), as a board person of the company. */
  function agentsApp(f: Chat, userId = f.userId) {
    return express().use(express.json()).use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [f.companyId],
        source: "session", isInstanceAdmin: false };
      next();
    }).use("/api", agentRoutes(db)).use(errorHandler);
  }
  /** After Resume: ORIGINAL has no live run and no wake that would start one, even after the bounded retry of the
   * stopped run is asked for and the Resume's passes run again; NEXT, sent after the Stop, is answered once. */
  async function expectStoppedOriginalNeverSent(f: Chat) {
    const nextId = await sendNext(f);
    await deliverConversationComments(db, f.chat, heartbeat.wakeup);
    await finishPause(f);
    await resume(f);
    await heartbeat.scheduleBoundedRetry((await firstRun(f)).id);
    await resume(f, { lifecycle: false });
    await report("stopped while a Pause cancelled it, resumed, NEXT:", f, nextId);
    expect(await liveRunsCarrying(f, f.originalId)).toEqual([]);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
    expect((await liveRunsCarrying(f, nextId)).length + (await unboundWakesCarrying(f, nextId)).length).toBe(1);
    expect(((await firstRun(f)).resultJson as { personStop?: { returned?: unknown[] } } | null)?.personStop?.returned)
      .toContain(f.originalId);
  }

  // A person presses Stop on the queued run as a Pause reaches it: the Stop reads the run as queued, and the Pause's
  // cancel of the same run (the claim's own cancel, or the Pause route's own stop) commits first, so the Stop's own
  // write finds the run changed. The cancel is held open on the run's row (a test trigger waits on a lock the test
  // holds) until the Stop's write waits on that row. The Stop still takes ORIGINAL back to the person's input box,
  // and nothing sends it at Resume.
  it.each([["the claim's own cancel", true], ["the Pause route's own stop", false]] as const)(
    "returns ORIGINAL to the person who stopped it when %s cancelled the queued run first, and never sends it", async (_label, viaClaim) => {
      const f = await seed();
      const run = await firstRun(f);
      await db.execute(sql.raw(`create or replace function pause_claim_hold_cancel() returns trigger language plpgsql as $$
        begin perform pg_advisory_xact_lock_shared(41057); return new; end $$`));
      await db.execute(sql.raw(`create trigger pause_claim_hold_cancel after update of status on heartbeat_runs
        for each row when (old.status = 'queued' and new.status = 'cancelled' and new.id = '${run.id}')
        execute function pause_claim_hold_cancel()`));
      let release!: () => void, held!: () => void;
      const released = new Promise<void>(resolve => { release = resolve; });
      const holding = new Promise<void>(resolve => { held = resolve; });
      const holder = db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(41057)`);
        held();
        await released;
      });
      await holding;
      try {
        const cancel = viaClaim ? dispatchWith(f, () => pausePerson(f))
          : pausePerson(f).then(() => heartbeat.cancelActiveForAgent(f.agentId));
        await untilWaitingOn(["advisory"]);
        const stop = request(agentsApp(f)).post(`/api/heartbeat-runs/${run.id}/cancel`).send({}).then(response => response);
        await untilWaitingOn(["transactionid", "tuple"]);
        release();
        await holder;
        await cancel;
        expect((await stop).status).toBe(200);
      } finally {
        release();
        await db.execute(sql.raw("drop trigger if exists pause_claim_hold_cancel on heartbeat_runs"));
      }
      expect(await firstRun(f)).toMatchObject({ status: "cancelled",
        error: viaClaim ? GATE_CANCEL : "Cancelled due to agent pause" });
      await expectStoppedOriginalNeverSent(f);
    }, 60_000);

  // The same Stop pressed just after the Pause's claim cancel, once its hand-back saved ORIGINAL for the Resume:
  // the Stop withdraws that receipt. Another person's Stop takes nothing of ORIGINAL back, and it is still sent once.
  it.each([["the person who sent it", true], ["another person", false]] as const)(
    "withdraws a Pause's saved ORIGINAL only when %s stops the run the Pause cancelled", async (_label, sender) => {
      const f = await seed();
      await dispatchWith(f, () => pausePerson(f));
      expect(await handBacks(f)).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
      let stopper = f.userId;
      if (!sender) {
        stopper = `user-${randomUUID()}`;
        await db.insert(authUsers).values({ id: stopper, name: "Other board person", email: `${stopper}@example.test`,
          createdAt: new Date(), updatedAt: new Date() });
        await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: stopper,
          status: "active", membershipRole: "owner" });
      }
      expect((await request(agentsApp(f, stopper)).post(`/api/heartbeat-runs/${(await firstRun(f)).id}/cancel`).send({})).status)
        .toBe(200);
      if (sender) {
        expect(await handBacks(f)).toMatchObject([{ status: "cancelled", runId: null }]);
        await expectStoppedOriginalNeverSent(f);
        return;
      }
      expect(await handBacks(f)).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
      await finishPause(f);
      await resume(f);
      expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
      expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
    }, 60_000);

  // Stacked holds: the agent Pause saved ORIGINAL's hand-back and NEXT is sent while paused. While the agent stays
  // paused, a person applies and releases a task Pause through its routes; applying it cancels the task's unclaimed
  // wakes. NEXT waits in the chat's outbox, but ORIGINAL's receipt is in none. After Resume, ORIGINAL is sent once,
  // in its own run ahead of NEXT, and NEXT once.
  it.each([["the claim's own cancel", true, false], ["the Pause route's own stop", false, false],
    ["the claim's own cancel, with the agent resumed before the task Pause is released", true, true]] as const)(
    "answers ORIGINAL exactly once after %s, a task Pause applied and released while paused, NEXT and Resume", async (label, viaClaim, resumeFirst) => {
      const f = await seed();
      if (viaClaim) await dispatchWith(f, () => pausePerson(f));
      else await pausePerson(f);
      await finishPause(f);
      expect(await handBacks(f)).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
      const nextId = await sendNext(f);
      expect(await deliverConversationComments(db, f.chat, heartbeat.wakeup)).toBe("deferred");
      const task = taskPauseRoutes(f);
      const holdId = await task.apply();
      await report(`${label}, task Pause applied:`, f, nextId);
      if (resumeFirst) {
        // A person's message is an interaction a task Pause lets through (isVerifiedIssueTreeControlInteractionWake),
        // so the kept receipt is sent at Resume even while the task Pause holds; releasing it adds nothing.
        await resume(f);
        expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
      }
      await task.release(holdId);
      await resume(f, { lifecycle: !resumeFirst });
      await report(`${label}, task Pause released, resumed:`, f, nextId);
      const original = await liveRunsCarrying(f, f.originalId);
      expect(original).toHaveLength(1);
      expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
      expect(carries(original[0]!.contextSnapshot, nextId)).toBe(false);
      expect((await liveRunsCarrying(f, nextId)).length + (await unboundWakesCarrying(f, nextId)).length).toBe(1);
    }, 60_000);

  // A budget stop of the agent cancels the scope's unclaimed wakes while the agent is paused. It keeps the receipt,
  // as the agent Pause's own stop does, and after Resume ORIGINAL is sent once (ahead of NEXT, sent while paused).
  it.each([["the claim's own cancel", true, false], ["the Pause route's own stop", false, false],
    ["the Pause route's own stop, with NEXT sent while paused", false, true]] as const)(
    "answers ORIGINAL exactly once after %s, then a budget stop of the agent while paused, and Resume", async (label, viaClaim, withNext) => {
      const f = await seed();
      if (viaClaim) await dispatchWith(f, () => pausePerson(f));
      else await pausePerson(f);
      await finishPause(f);
      const nextId = withNext ? await sendNext(f) : undefined;
      if (withNext) expect(await deliverConversationComments(db, f.chat, heartbeat.wakeup)).toBe("deferred");
      await heartbeat.cancelBudgetScopeWork({ companyId: f.companyId, scopeType: "agent", scopeId: f.agentId });
      expect(await handBacks(f)).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
      await resume(f);
      await report(`${label}, budget stop while paused, resumed:`, f, nextId);
      const original = await liveRunsCarrying(f, f.originalId);
      expect(original).toHaveLength(1);
      expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
      if (nextId) {
        expect(carries(original[0]!.contextSnapshot, nextId)).toBe(false);
        expect((await liveRunsCarrying(f, nextId)).length + (await unboundWakesCarrying(f, nextId)).length).toBe(1);
      }
    }, 60_000);

  // A company pause while the agent is paused adds its hold to the paused agent; nothing it runs cancels the receipt.
  // After the company resumes and the person resumes the agent, ORIGINAL is sent once.
  it("answers ORIGINAL exactly once after a company pause and resume while the agent is paused", async () => {
    const f = await seed();
    await dispatchWith(f, () => pausePerson(f));
    await finishPause(f);
    const companiesSvc = companyService(db);
    const hold = (companyStatus: "paused" | "active") => db.transaction(tx => applyAgentPolicyHoldsInTransaction(
      tx as never, effects, f.companyId, f.agentId, { companyStatus }));
    await companiesSvc.update(f.companyId, { status: "paused" });
    await hold("paused");
    expect(await handBacks(f)).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
    await companiesSvc.update(f.companyId, { status: "active" });
    await hold("active");
    await resume(f);
    await report("company paused and resumed while paused, resumed:", f);
    expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(1);
    expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
  }, 60_000);

  // What must still hold: a stop that discards the work still discards a Pause's saved message: a subtree cancel
  // operation (it shares the task Pause's cancel), and an agent termination's stop.
  it.each(["a subtree cancel operation", "an agent termination's stop"] as const)("lets %s cancel a Pause's saved message", async (stop) => {
    const f = await seed();
    await pausePerson(f);
    await finishPause(f);
    if (stop === "a subtree cancel operation") await issueTreeControlService(db).cancelUnclaimedWakeupsForTree(f.companyId, f.issueId,
      "Cancelled because a subtree cancel operation was applied");
    else await heartbeat.agentInvocationStopBlocker([f.agentId], AGENT_LIFECYCLE_STOP_REASON);
    expect(await handBacks(f)).toMatchObject([{ status: "cancelled", runId: null }]);
  }, 60_000);

  // A receipt that a task Pause or a budget stop cancelled before they kept it, while ORIGINAL was still owed: the
  // stopped run's bounded retry restores the receipt, once, and sends nothing itself. Input deleted since is not
  // restored, and a receipt cancelled for another reason (a person's Stop that returned the input leaves none) stays
  // cancelled.
  it.each([["owed", 1], ["owed, cancelled by a budget stop", 1], ["deleted", 0], ["cancelled for another reason", 0]] as const)(
    "restores a receipt a task Pause or budget stop cancelled only while ORIGINAL is owed (%s)", async (state, runs) => {
      const f = await seed();
      await dispatchWith(f, () => pausePerson(f));
      await finishPause(f);
      // The text the task Pause's route, or the budget stop, wrote on the wakes it cancelled.
      await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(),
        error: state === "cancelled for another reason" ? null : state === "owed, cancelled by a budget stop"
          ? "Cancelled due to budget pause" : "Cancelled because an active subtree pause hold was created" })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId),
          sql`${agentWakeupRequests.idempotencyKey} like 'continuous-unanswered:%'`));
      if (state === "deleted") await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, f.originalId));
      await resume(f, { retryFirst: true });
      // Repeated passes add nothing.
      await heartbeat.scheduleBoundedRetry((await firstRun(f)).id);
      await resume(f, { lifecycle: false });
      await report(`receipt cancelled before (${state}), resumed:`, f);
      expect(await liveRunsCarrying(f, f.originalId)).toHaveLength(runs);
      expect(await unboundWakesCarrying(f, f.originalId)).toEqual([]);
    }, 60_000);

  // What must still hold: a company or budget pause continues its stopped work through its own owner, and a
  // terminated agent's work is not handed back. The same claim cancel under those writes no Pause hand-back.
  it.each([
    ["a company pause", "paused", { companyStatus: "paused" as const, companyPauseReason: null }],
    ["a company budget pause", "paused", { companyStatus: "paused" as const, companyPauseReason: "budget" }],
    ["an agent budget hold", "paused", { budget: true }],
    ["a termination", "terminated", { terminate: true }],
  ])("writes no Pause hand-back when the claim cancels under %s", async (label, reason, hold) => {
    const f = await seed();
    await dispatchWith(f, async () => {
      if ("terminate" in hold) {
        await lifecycle.terminateAgent(f.agentId);
        return;
      }
      if ("companyStatus" in hold) await db.update(companies).set({ status: hold.companyStatus, pauseReason: hold.companyPauseReason,
        pausedAt: new Date() }).where(eq(companies.id, f.companyId));
      await db.transaction(tx => applyAgentPolicyHoldsInTransaction(tx as never, effects, f.companyId, f.agentId,
        "budget" in hold ? { budget: true } : { companyStatus: hold.companyStatus }));
    });
    await report(`held (${label}):`, f);
    expect(await firstRun(f)).toMatchObject({ status: "cancelled", error: `Cancelled because the agent is not invokable: ${reason}` });
    expect(await handBacks(f)).toEqual([]);
  }, 60_000);
});
