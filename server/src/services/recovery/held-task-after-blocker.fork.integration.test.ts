/// <reference lib="es2024.promise" />
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { completingBackend } from "../../__tests__/helpers/completing-native-backend.js";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart-fixture.js";
import { errorHandler } from "../../middleware/index.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { heartbeatService } from "../heartbeat.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { createSystemRecovery } from "../system-recovery-state.js";

describe("resuming a failed task after its blockers finish", () => {
  // Each test has its own agent. Close its tasks after checking them so the
  // next test's worker (including its future clock) cannot revisit this hold.
  const cleanups: (() => Promise<void>)[] = [];
  afterEach(async () => {
    try { for (const cleanup of cleanups.splice(0)) await cleanup(); } finally { resetProcessRunAdmissionForTests(); }
  });

  const fixture = nativeRestartFixture();
  async function held(note: "here" | "older" | "wrong" | "missing" = "here", days = 0, oldBlocker = false,
    secondEndsOverloaded = false) {
    const { temporary, companyId } = fixture.current;
    const db = createDb(temporary.connectionString);
    const agentId = randomUUID(), other = randomUUID(), userId = randomUUID(), issueId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    for (const id of [agentId, other]) await db.insert(agents).values({ companyId, id, name: id, role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ companyId, id: issueId, title: "Review", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, createdByUserId: userId,
      // A previous decision rules out the old receipt-less timestamp guess.
      lastStatusDecisionId: note === "missing" ? null : randomUUID() });
    let old: typeof issues.$inferSelect | undefined;
    if (oldBlocker) {
      [old] = await db.insert(issues).values({ companyId, title: "Earlier work", status: "in_progress",
        assigneeAgentId: other, responsibleUserId: userId }).returning();
      await request(app()).patch(`/api/issues/${old!.id}`).send({ status: "done" }).expect(200);
      await request(app()).post(`/api/issues/${issueId}/dependencies`).send({ add: [old!.id] }).expect(200);
    }
    const starts: string[] = [];
    const prior = note === "older" ? randomUUID() : null;
    if (prior) await db.insert(heartbeatRuns).values({ companyId, agentId, id: prior, issueId, status: "succeeded",
      invocationSource: "assignment", startedAt: new Date(), finishedAt: new Date() });
    const provider = completingBackend(db, { finishesTask: true });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: execution => {
      starts.push(execution.binding.runId);
      const backend = provider(execution);
      if (starts.length === 1) backend.openSession = async () => { throw new Error("Interrupted before a session checkpoint"); };
      else if (secondEndsOverloaded && starts.length === 2) {
        const open = backend.openSession;
        backend.openSession = async input => {
          const session = await open(input);
          return { ...session, async *events() {
            for await (const event of session.events()) yield event.eventType !== "turn.completed" ? event
              : { ...event, eventType: "turn.failed", payload: { status: "failed", error: { codexErrorInfo: "serverOverloaded" } } };
          }, result: async () => {
            const done = await session.result();
            if (!done) return done;
            return { ...done, result: { ...done.result, reportedWorkDisposition: "needs_review" as const },
              terminal: { schema: "paperclip.prp.terminal.v1" as const, runTerminalState: "failed" as const,
                turnTerminalState: "failed" as const, reportedWorkDisposition: "needs_review" as const } };
          } };
        };
      }
      return backend;
    } });
    const failure = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    await heartbeat.drainActiveRunExecutions();
    const runId = failure!.id;
    const page = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold?.evidence.nativeFailureBlock).toEqual({ runId, statusVersion: (await page()).statusVersion });
    expect((await runs()).find(r => r.id === runId)).toMatchObject({ status: "failed", errorCode: "native_session_interrupted" });
    // Recreate a historical no-replay settlement. Today's active interruption is
    // handled immediately, even if it is old; it never enters the backlog as-is.
    const actions = issueRecoveryActionService(db);
    const scope = { companyId, sourceIssueId: issueId };
    const receipt = hold!.evidence.nativeFailureBlock;
    if (prior) {
      await db.update(issueRecoveryActions).set({ evidence: { runId: prior, nativeFailureBlock: receipt } })
        .where(eq(issueRecoveryActions.id, hold!.id));
      await actions.resolveActiveForIssue({ ...scope, actionId: hold!.id, status: "cancelled", outcome: "cancelled" });
    }
    const evidence = { runId, originalFailureCode: hold!.cause,
      ...(note === "here" ? { nativeFailureBlock: receipt } : note === "wrong"
        ? { nativeFailureBlock: { runId: randomUUID(), statusVersion: (await page()).statusVersion } } : {}),
      systemRecovery: { ...createSystemRecovery(runId), state: "complete", phase: "reconcile_effects" },
      automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId,
        actionOutcome: "unknown", recordedAt: new Date().toISOString() } };
    await actions.upsertSourceScoped({ ...scope, kind: "active_run_watchdog", ownerType: "system", returnOwnerAgentId: agentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: randomUUID(), nextAction: "Files saved", evidence });
    const settled = await actions.resolveActiveForIssue({ ...scope, status: "resolved", outcome: "blocked" });
    expect(settled?.evidence.nativeFailureBlock).toEqual(evidence.nativeFailureBlock);
    closeProcessRunAdmission();
    function app(actor?: { agentId: string; runId: string }, server = db) {
      const a = express();
      a.use(express.json());
      a.use((req, _res, next) => {
        req.actor = actor ? { type: "agent", source: "agent_jwt", companyId, ...actor }
          : { type: "board", source: "local_implicit", userId };
        next();
      });
      a.use("/api", issueRoutes(server, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), companyId)))));
      a.use("/api", headlessQueuesEventsRoutes(server));
      a.use(errorHandler);
      return a;
    }
    const edit = async (body: object, actor?: { agentId: string; runId: string }, id: string = issueId) => {
      const reply = await request(app(actor)).patch(`/api/issues/${id}`).send(body);
      expect(reply.status, reply.body.error).toBe(200);
    };
    cleanups.push(async () => {
      if ((await page()).status === "blocked") await edit({ status: "cancelled" });
      await heartbeat.drainActiveRunExecutions();
    });
    // Hold a real dispatch slot on a separate task until its provider is released.
    async function occupied(id: string, work: (actor: { agentId: string; runId: string }) => Promise<void>) {
      const [side] = await db.insert(issues).values({ companyId, title: "Coordination", status: "in_progress",
        assigneeAgentId: id, responsibleUserId: userId }).returning();
      const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
      const busy = heartbeatService(db, { nativeSessionBackendFactory: execution => {
        const backend = provider(execution);
        return { ...backend, openSession: async input => {
          entered.resolve();
          await release.promise;
          return backend.openSession(input);
        } };
      } });
      resetProcessRunAdmissionForTests();
      try {
        const sideRun = await busy.wakeup(id, { source: "on_demand", triggerDetail: "manual", reason: "manual",
          payload: { issueId: side!.id }, contextSnapshot: { issueId: side!.id } });
        await entered.promise;
        await work({ agentId: id, runId: sideRun!.id });
      } finally {
        closeProcessRunAdmission();
        release.resolve();
        await busy.drainActiveRunExecutions();
      }
    }
    const blocker = async () => (await db.insert(issues).values({ companyId, title: "Check", status: "in_progress",
      responsibleUserId: userId, assigneeAgentId: other }).returning())[0]!.id;
    const finish = (id: string) => edit({ status: "done" }, undefined, id);
    const pass = async (server = db, ahead = 0, worker = heartbeat) => {
      await settleUnrecoverableExecutions(server, new Date(Date.now() + (days * 1440 + 20 + ahead) * 60_000));
      await deliverReconciledExecutions(server, worker.wakeup);
      await worker.resumeDeferredExecutionReceipts({ companyId, onError: e => { throw e; } });
    };
    const next = async () => (await runs()).filter(r => r.id !== runId && r.id !== prior);
    const drain = async () => {
      await heartbeat.drainActiveRunExecutions();
      resetProcessRunAdmissionForTests();
      await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
      await heartbeat.drainActiveRunExecutions();
      closeProcessRunAdmission();
    };
    const check = async (once: boolean) => {
      await heartbeat.drainActiveRunExecutions();
      await pass();
      await drain();
      const first = await next();
      await pass(db, 130);
      await drain();
      const result = await next();
      const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, settled!.id));
      console.log("result", JSON.stringify({ issueId, runId, status: (await page()).status, check: action?.evidence.freshContinuationCheck,
        next: result.map(r => [r.id, r.status, r.errorCode, r.contextSnapshot?.wakeReason]) }));
      expect(result.map(r => r.status)).toEqual(once ? ["succeeded"] : []);
      expect(first.map(r => r.id)).toEqual(result.map(r => r.id));
      expect(starts).toEqual([runId, ...result.map(r => r.id)]);
      const read = await request(app()).get(`/api/issues/${issueId}`).expect(200);
      expect(read.body.status).toBe(once ? "done" : "blocked");
    };
    return { db, app, runId, page, next, heartbeat, companyId, issueId, userId, agentId, other, old: old?.id, starts, edit, blocker, finish, pass,
      check, drain, occupied, connection: temporary.connectionString };
  }

  type Held = Awaited<ReturnType<typeof held>>;
  async function child(t: Held) {
    const reply = await request(t.app()).post(`/api/issues/${t.issueId}/children`)
      .send({ title: "Required review", status: "todo", assigneeAgentId: t.other, blockParentUntilDone: true });
    expect(reply.status, reply.body.error).toBe(201);
    return reply.body.id as string;
  }

  for (const days of [0, 4]) {
    it.each(["child", "dependencies"])(`%s after ${days} days and 20 minutes`, async route => {
      const t = await held("here", days);
      const id = route === "child" ? await child(t) : await t.blocker();
      if (route === "dependencies") {
        const reply = await request(t.app()).post(`/api/issues/${t.issueId}/dependencies`).send({ add: [id] });
        expect(reply.status, reply.body.error).toBe(200);
      }
      await t.pass();
      expect(await t.next()).toEqual([]);
      await t.finish(id);
      await t.check(true);
    });
  }

  it("an already completed dependency predating the failure does not refresh it", async () => {
    await (await held("here", 4, true)).check(false);
  });

  // Another agent's edit can start the task at once; the server's regular look for finished blockers comes later.
  async function lookForFinishedBlockers(t: Held) {
    resetProcessRunAdmissionForTests();
    await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId, issueId: t.issueId });
    await t.heartbeat.drainActiveRunExecutions();
    closeProcessRunAdmission();
  }

  for (const editor of ["board", "other"] as const) {
    it.each(["saved again", "removed and named again", "second one added and removed"])(
      `a dependency completed before the failure, %s by ${editor}, is no new work`, async way => {
        const t = await held("here", 4, true), done = t.old!;
        const change = async (actor?: { agentId: string; runId: string }) => {
          if (way === "removed and named again") await t.edit({ blockedByIssueIds: [] }, actor);
          if (way === "second one added and removed") await t.edit({ blockedByIssueIds: [done, await t.blocker()] }, actor);
          await t.edit({ blockedByIssueIds: [done] }, actor);
        };
        if (editor === "board") await change();
        else await t.occupied(t.other, change);
        await lookForFinishedBlockers(t);
        await t.check(false);
      });
  }

  it("saying done again on a dependency completed before the failure is no new work", async () => {
    const t = await held("here", 4, true);
    await t.finish(t.old!);
    await t.check(false);
  });

  it.each([0, 4])("the blocker is finished by an agent, %s days", async days => {
    const t = await held("here", days), id = await t.blocker();
    await t.edit({ blockedByIssueIds: [id] });
    await t.occupied(t.other, actor => t.edit({ status: "done" }, actor, id));
    await lookForFinishedBlockers(t);
    await t.check(true);
  });

  it("four days, a start was refused in between", async () => {
    const t = await held("here", 4), id = await t.blocker(), now = new Date();
    // The older servers left this run behind when a wake met the hold.
    await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, nativeIssueId: t.issueId,
      invocationSource: "assignment", runtimeMode: "native", status: "cancelled", errorCode: "execution_reconciliation_required",
      createdAt: now, finishedAt: now, contextSnapshot: { issueId: t.issueId } });
    await t.edit({ blockedByIssueIds: [id] });
    await t.finish(id);
    await t.pass();
    await t.drain();
    expect((await t.next()).filter(r => r.startedAt).map(r => r.status)).toEqual(["succeeded"]);
    expect((await t.page()).status).toBe("done");
  });

  it.each([false, true])("the resumed run ends on an overloaded provider and its retry goes on, hand-off = %s", async handoff => {
    const t = await held("here", 0, false, true);
    if (handoff) {
      const id = await t.blocker();
      await t.edit({ blockedByIssueIds: [id] });
      await t.finish(id);
      await t.heartbeat.drainActiveRunExecutions();
    }
    await t.pass();
    await t.drain();
    expect((await t.next()).map(r => r.status).sort()).toEqual(["failed", "scheduled_retry"]);
    resetProcessRunAdmissionForTests();
    await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3 * 3_600_000));
    await t.drain();
    expect((await t.next()).map(r => r.status).sort()).toEqual(["failed", "succeeded"]);
    expect((await t.page()).status).toBe("done");
  });

  it.each(["same", "different", "child", "dependencies"])("second hand-off to %s blocker", async kind => {
    const t = await held(), a = await t.blocker();
    await t.edit({ blockedByIssueIds: [a] });
    let last: string;
    if (kind === "child") {
      last = await child(t);
      await t.finish(a);
    } else {
      await t.edit({ blockedByIssueIds: [] });
      last = kind === "same" ? a : await t.blocker();
      if (kind === "dependencies") {
        // A pass can see the empty list before a versionless addition.
        await t.pass();
        await request(t.app()).post(`/api/issues/${t.issueId}/dependencies`).send({ add: [last] }).expect(200);
      } else await t.edit({ blockedByIssueIds: [last] });
    }
    await t.pass();
    expect(await t.next()).toEqual([]);
    await t.finish(last);
    await t.check(true);
  });

  it("removing all blockers after a second hand-off does not finish one", async () => {
    const t = await held();
    await t.edit({ blockedByIssueIds: [await t.blocker()] });
    await child(t);
    await t.edit({ blockedByIssueIds: [] });
    await t.check(false);
  });

  it("control", async () => { await (await held()).check(true); });

  it.each(["board", "self", "other"] as const)("blocker only by %s", async actor => {
    const t = await held();
    const id = await t.blocker();
    const change = { blockedByIssueIds: [id] };
    if (actor === "board") await t.edit(change);
    else await t.occupied(actor === "self" ? t.agentId : t.other, who => t.edit(change, who));
    await t.pass();
    expect(await t.next()).toEqual([]);
    await t.finish(id);
    await t.check(true);
  });

  it.each([
    ["explicit Blocked", "here", 0, true],
    ["unchanged assignee", "here", 0, false],
    ["closed older record alone", "older", 0, null],
    ["closed older record with blocker", "older", 0, false],
    ["four days, blocker only", "here", 4, false],
    ["four days, explicit Blocked", "here", 4, true],
    ["four days, older record", "older", 4, false],
    ["four days, no hand-off", "here", 4, null],
  ] as const)("%s", async (name, note, days, explicit) => {
    const t = await held(note, days);
    if (explicit !== null) {
      const id = await t.blocker();
      await t.edit({ blockedByIssueIds: [id], ...(explicit ? { status: "blocked" } : {}),
        ...(name.startsWith("unchanged") ? { assigneeAgentId: t.agentId } : {}) });
      await t.pass();
      expect(await t.next()).toEqual([]);
      await t.finish(id);
    }
    await t.check(!days || explicit !== null);
  });

  it("the second edit adds another blocker; both must finish", async () => {
    const t = await held(), a = await t.blocker(), b = await t.blocker();
    await t.edit({ blockedByIssueIds: [a] });
    await t.edit({ blockedByIssueIds: [a, b] });
    await t.finish(a);
    await t.pass();
    expect((await t.page()).status).toBe("blocked");
    await t.drain();
    expect(await t.next()).toEqual([]);
    await t.finish(b);
    await t.check(true);
  });

  for (const when of ["before", "after"]) {
    it.each(["board", "other", "named owner", "reassigned", "backlog", "gap"])(
      `%s ${when} dependency edit`, async decision => {
        const t = await held(), id = await t.blocker();
        const link = () => t.edit({ blockedByIssueIds: [id] });
        if (when === "after") await link();
        if (decision === "board") await t.edit({ status: "blocked" });
        if (decision === "other") await t.occupied(t.other, actor => t.edit({ status: "blocked" }, actor));
        if (decision === "named owner") await t.edit({ unblockDescriptor: { owner: "board", action: "Confirm release." } });
        if (decision === "reassigned") {
          await t.edit({ assigneeAgentId: t.other, blockedByIssueIds: [id] });
          await t.edit({ assigneeAgentId: t.agentId, blockedByIssueIds: [id] });
        }
        if (decision === "backlog") {
          await t.edit({ status: "backlog" });
          await t.edit({ status: "blocked", blockedByIssueIds: [when === "after" ? id : await t.blocker()] });
        }
        // Simulate an unlogged version, without removing any history.
        if (decision === "gap") await t.db.update(issues).set({ statusVersion: sql`${issues.statusVersion} + 1` })
          .where(eq(issues.id, t.issueId));
        if (when === "before") await link();
        await t.finish(id);
        await t.check(false);
      });
  }

  it.each([true, false])("25 self repeats; board decision = %s", async board => {
    const t = await held(), id = await t.blocker();
    if (board) await t.edit({ status: "blocked" });
    const before = (await t.page()).statusVersion;
    await t.occupied(t.agentId, async actor => {
      for (let n = 0; n < 25; n++) await t.edit({ status: "blocked" }, actor);
    });
    expect((await t.page()).statusVersion).toBe(before + 25);
    await t.edit({ blockedByIssueIds: [id] });
    await t.finish(id);
    await t.check(!board);
  }, 90_000);

  it("two servers race completion, a message and disposition", async () => {
    const t = await held(), id = await t.blocker();
    await t.edit({ blockedByIssueIds: [id] });
    const db2 = createDb(t.connection);
    const second = heartbeatService(db2, { nativeSessionBackendFactory: completingBackend(db2, { finishesTask: true }) });
    await Promise.all([t.finish(id), t.pass(), t.pass(db2, 0, second),
      request(t.app(undefined, db2)).post(`/api/issues/${t.issueId}/comments`).send({ body: "Please check March." }).expect(201)]);
    await t.check(true);
  });

  it.each(["remove", "cancel"])("%s without completing any blocker", async way => {
    const t = await held(), id = await t.blocker();
    await t.edit({ blockedByIssueIds: [id] });
    if (way === "remove") await t.edit({ blockedByIssueIds: [] });
    else await t.edit({ status: "cancelled" }, undefined, id);
    await t.check(false);
  });

  it("another run's receipt at the exact version is not proof", async () => {
    await (await held("wrong")).check(false);
  });

  it.each(["wrong", "missing"] as const)("%s receipt", async note => {
    const t = await held(note), id = await t.blocker();
    await t.edit({ blockedByIssueIds: [id] });
    await t.finish(id);
    // A failure from before receipts existed is matched by its time, as before.
    await t.check(note === "missing");
  });
});
