// test-budget:allow-standalone-db: fork-only RED for the low-trust child stop relay across native and recovery paths; the upstream relay suites are not in this base.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  completionContracts,
  createDb,
  heartbeatRuns,
  issueComments,
  issueRelations,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  workAssessments,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { readChatControlNativeParent } from "../services/chat-control-recovery-stop.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { recoveryService } from "../services/recovery/index.js";
import { commitNativeStatusDecision } from "../services/native-runtime/status-decision-committer.js";
import {
  NATIVE_STATUS_ARBITER_POLICY_VERSION,
  type NativeStatusDecision,
} from "../services/native-runtime/status-arbiter.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { seedCompanyWithBoardAccess } from "./helpers/route-test-harness.js";
import { acknowledgeBlockedNotice, scheduleNoticeRetry } from "./helpers/stop-relay.fork.js";
import { claimFirstTurnQueuedInput } from "../services/native-runtime/first-turn-queued-input.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";

const support = await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;

type RelayFixture = {
  companyId: string;
  boardActor: Express.Request["actor"];
  parentAgentId: string;
  childAgentId: string;
  parentId: string;
  childId: string;
  childIdentifier: string;
};

type NativeRelayFixture = RelayFixture & {
  runId: string;
  assessmentId: string;
  priorStatusVersion: number;
  priorDecisionId: string | null;
};

function waitForCondition(assertion: () => Promise<void>, timeoutMs = 5_000) {
  return vi.waitFor(assertion, { timeout: timeoutMs, interval: 50 });
}

describePostgres("low-trust child stop relay on every path", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-low-trust-stop-relay-");
    db = createDb(database.connectionString, { maxConnections: 4 });
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await database?.cleanup();
  });

  async function seedRelayFixture(options: { nativeRun?: boolean } = {}) {
    const { companyId, userId, actor: boardActor } = await seedCompanyWithBoardAccess(db, "Low-trust stop relay");
    await db.insert(authUsers).values({
      id: userId,
      name: "Relay board",
      email: `${userId}@example.test`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    const prefix = `LT${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`;
    await db
      .update(companies)
      .set({ defaultResponsibleUserId: userId, issuePrefix: prefix })
      .where(eq(companies.id, companyId));
    const [parentAgent] = await db
      .insert(agents)
      .values({
        companyId,
        name: "Parent owner",
        role: "engineer",
        adapterType: "process",
        adapterConfig: {
          command: process.execPath,
          args: ["-e", "process.exit(0)"],
        },
        status: "active",
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
        permissions: {},
      })
      .returning();
    const [childAgent] = await db
      .insert(agents)
      .values({
        companyId,
        name: "Contained child",
        role: "engineer",
        adapterType: "process",
        adapterConfig: {},
        status: "active",
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
        permissions: {},
      })
      .returning();
    const [parent] = await db
      .insert(issues)
      .values({
        companyId,
        title: "Parent task",
        identifier: `${prefix}-1`,
        issueNumber: 1,
        status: "in_progress",
        assigneeAgentId: parentAgent!.id,
      })
      .returning();
    const [child] = await db
      .insert(issues)
      .values({
        companyId,
        parentId: parent!.id,
        title: "Contained child task",
        identifier: `${prefix}-2`,
        issueNumber: 2,
        status: "in_progress",
        assigneeAgentId: childAgent!.id,
      })
      .returning();
    await db
      .update(agents)
      .set({
        permissions: {
          trustPreset: "low_trust_review",
          authorizationPolicy: {
            trustBoundary: {
              mode: "low_trust_review",
              companyId,
              rootIssueId: child!.id,
            },
          },
        },
      })
      .where(eq(agents.id, childAgent!.id));

    const fixture: RelayFixture = {
      companyId,
      boardActor: boardActor as unknown as Express.Request["actor"],
      parentAgentId: parentAgent!.id,
      childAgentId: childAgent!.id,
      parentId: parent!.id,
      childId: child!.id,
      childIdentifier: child!.identifier ?? child!.id,
    };
    if (!options.nativeRun) return fixture;

    const contractId = randomUUID();
    const resultId = randomUUID();
    const assessmentId = randomUUID();
    const runId = randomUUID();
    await db.insert(completionContracts).values({
      id: contractId,
      companyId,
      issueId: child!.id,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "low-trust-stop-relay-red",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "1", objective: "Stop relay RED fixture", criteria: [] },
      canonicalSha256: `contract-${contractId}`,
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId: childAgent!.id,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: child!.id,
      completionContractId: contractId,
      completionContractSha256: `contract-${contractId}`,
      contextSnapshot: { issueId: child!.id },
    });
    await db.insert(nativeRunResults).values({
      id: resultId,
      companyId,
      issueId: child!.id,
      runId,
      completionContractId: contractId,
      serverFingerprint: `fp-${resultId}`,
      schemaStatus: "accepted",
      resultJson: {},
      canonicalSha256: `sha-${resultId}`,
    });
    await db.insert(workAssessments).values({
      id: assessmentId,
      companyId,
      issueId: child!.id,
      runId,
      contractId,
      resultId,
      triggerKind: "native_result",
      triggerActorCompanyId: companyId,
      priorIssueStatus: "in_progress",
      priorStatusVersion: child!.statusVersion,
      policyVersion: "low-trust-stop-relay-red",
      assessmentJson: {},
      inputDigest: `assessment-${assessmentId}`,
    });
    await db.insert(nativeRunFinalizations).values({
      runId,
      companyId,
      issueId: child!.id,
      phase: "arbitrating",
      resultId,
    });
    const nativeFixture: NativeRelayFixture = {
      ...fixture,
      runId,
      assessmentId,
      priorStatusVersion: child!.statusVersion,
      priorDecisionId: child!.lastStatusDecisionId,
    };
    return nativeFixture;
  }

  async function commitNativeStatus(fixture: NativeRelayFixture, status: "blocked" | "cancelled") {
    const decision: NativeStatusDecision = {
      policyVersion: NATIVE_STATUS_ARBITER_POLICY_VERSION,
      statusAction: status,
      toStatus: status,
      reasonCode: "low_trust_stop_relay_test",
      unblockDescriptor: null,
      effects: [],
    };
    return commitNativeStatusDecision({
      db,
      companyId: fixture.companyId,
      issueId: fixture.childId,
      runId: fixture.runId,
      assessmentId: fixture.assessmentId,
      priorStatus: "in_progress",
      priorStatusVersion: fixture.priorStatusVersion,
      priorDecisionId: fixture.priorDecisionId,
      decision,
    });
  }

  function routeApp(actor: Express.Request["actor"]) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = actor;
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    return app;
  }

  async function parentRelayState(parentId: string, parentAgentId: string, childId: string) {
    const comments = await db
      .select()
      .from(issueComments)
      .where(eq(issueComments.issueId, parentId));
    const wakes = await db
      .select()
      .from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.agentId, parentAgentId));
    const commentWakes = wakes.filter((wake) => wake.reason === "issue_commented");
    const activities = await db
      .select()
      .from(activityLog)
      .where(
        and(
          eq(activityLog.entityId, parentId),
          eq(activityLog.action, "issue.comment_added"),
        ),
      );
    return { comments, wakes, commentWakes, activities, childId };
  }

  async function expectOneRelay(
    fixture: RelayFixture,
    status: "blocked" | "cancelled",
    format: "dependency" | "child" | "linked" = "runId" in fixture ? "child" : "linked",
  ) {
    const state = await parentRelayState(
      fixture.parentId,
      fixture.parentAgentId,
      fixture.childId,
    );
    expect(
      state.comments,
      `parent comments: ${state.comments.map((comment) => `${comment.authorType}:${comment.body}`).join(" || ")}`,
    ).toHaveLength(1);
    const relay = state.comments[0]!;
    expect(relay.authorType).toBe("system");
    if (format !== "linked") {
      expect(relay.body).toBe(format === "dependency" ? "A prerequisite needs attention. Check this task's dependencies."
        : "A child task needs attention. Check this task's children.");
      expect(relay.clientRequestId).toMatch(/^dependency-stop:[0-9a-f]{64}$/);
      const visible = JSON.stringify([relay, state.activities, state.wakes]);
      for (const field of [fixture.childId, fixture.childIdentifier, fixture.childAgentId, "childStatus"]) expect(visible).not.toContain(field);
    } else {
      expect(relay.body).toContain(`transitioned to \`${status}\``);
      expect(relay.body).toContain(fixture.childIdentifier);
    }
    expect(
      state.commentWakes,
      "parent issue_commented wakes",
    ).toHaveLength(1);
    expect(state.commentWakes[0]).toMatchObject({
      reason: "issue_commented",
      payload: expect.objectContaining({
        issueId: fixture.parentId,
        commentId: relay.id,
      }),
    });
    expect(state.activities, "parent child_stop_relay activities").toHaveLength(1);
    expect(state.activities[0]!.details).toMatchObject(format !== "linked" ? {
      source: format === "dependency" ? "dependency_stop_relay" : "child_stop_relay", commentId: relay.id,
    } : {
      source: "child_stop_relay",
      commentId: relay.id,
      childIssueId: fixture.childId,
      childStatus: status,
    });
    return state;
  }

  it("CONTROL: a board route PATCH of a low-trust child to blocked writes one relay and one wake, and a second move writes none", async () => {
    const fixture = await seedRelayFixture();
    const app = routeApp(fixture.boardActor);

    const blockPatch = {
      status: "blocked",
      unblockDescriptor: { owner: "board", action: "Inspect the contained child" },
    };
    const first = await request(app)
      .patch(`/api/issues/${fixture.childId}`)
      .send(blockPatch);
    expect(first.status, JSON.stringify(first.body)).toBe(200);

    await waitForCondition(async () => {
      const state = await parentRelayState(
        fixture.parentId,
        fixture.parentAgentId,
        fixture.childId,
      );
      expect(
        state.commentWakes,
        `wakes: ${JSON.stringify(state.wakes.map((wake) => ({ reason: wake.reason, status: wake.status, error: wake.error })))}`,
      ).toHaveLength(1);
    });
    await heartbeatService(db).drainActiveRunExecutions();
    await expectOneRelay(fixture, "blocked");

    const reopened = await request(app)
      .patch(`/api/issues/${fixture.childId}`)
      .send({ status: "in_progress" });
    expect(reopened.status, JSON.stringify(reopened.body)).toBe(200);
    const second = await request(app)
      .patch(`/api/issues/${fixture.childId}`)
      .send(blockPatch);
    expect(second.status, JSON.stringify(second.body)).toBe(200);

    await heartbeatService(db).drainActiveRunExecutions();
    await expectOneRelay(fixture, "blocked");
  }, 60_000);

  it.each(["done", "cancelled"])("keeps the ordinary last-child %s report when no stop was relayed", async status => {
    const f = await seedRelayFixture();
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, f.childAgentId));
    await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 3_600_000) }).where(eq(issues.id, f.parentId));
    await request(routeApp(f.boardActor)).patch(`/api/issues/${f.childId}`).send({ status }).expect(200);
    await waitForCondition(async () => {
      const state = await parentRelayState(f.parentId, f.parentAgentId, f.childId);
      expect(state.wakes).toMatchObject([{ reason: "issue_children_completed" }]);
      expect(state.comments).toHaveLength(0);
    });
    await heartbeatService(db).drainActiveRunExecutions();
  });

  it.each(["route", "native"])("keeps the %s run's own trust boundary after a stop clears checkout", async path => {
    const f = await seedRelayFixture({ nativeRun: true }) as NativeRelayFixture;
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, f.childAgentId));
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.childId, executionPolicy: {
      trustPreset: "low_trust_review", authorizationPolicy: { trustBoundary: {
        mode: "low_trust_review", companyId: f.companyId, rootIssueId: f.childId,
      } },
    } } }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ checkoutRunId: f.runId, executionRunId: f.runId }).where(eq(issues.id, f.childId));
    if (path === "native") await commitNativeStatus(f, "blocked");
    else await request(routeApp(f.boardActor)).patch(`/api/issues/${f.childId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect the contained child" },
    }).expect(200);
    await expectOneRelay(f, "blocked", path === "native" ? "child" : "linked");
  });

  it("does not dispatch an unrelated system comment as a child stop", async () => {
    const f = await seedRelayFixture();
    await db.insert(agentWakeupRequests).values({
      companyId: f.companyId, agentId: f.parentAgentId, source: "automation", triggerDetail: "system",
      requestedByActorType: "system", requestedByActorId: "issue_stop_relay", reason: "issue_commented",
      payload: { issueId: f.parentId, commentId: randomUUID() },
    });
    const worker = heartbeatService(db);
    await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
    const state = await parentRelayState(f.parentId, f.parentAgentId, f.childId);
    expect(state.wakes).toMatchObject([{ status: "queued", claimedAt: null, runId: null }]);
  });

  it.each(["agent", "company", "task", "key", "reason"])("does not accept a mismatched relay %s as chat-control proof", async mismatch => {
    const f = await seedRelayFixture();
    await request(routeApp(f.boardActor)).patch(`/api/issues/${f.childId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect the contained child" },
    }).expect(200);
    const { commentWakes: [wake] } = await expectOneRelay(f, "blocked");
    const scope = { companyId: f.companyId, issueId: f.parentId, agentId: f.parentAgentId };
    const read = () => readChatControlNativeParent(db, scope, `native-status-wake-dispatch:${wake!.id}`);
    expect(await read()).toEqual({ kind: "clear" });
    if (mismatch === "agent") scope.agentId = f.childAgentId;
    if (mismatch === "company") scope.companyId = randomUUID();
    if (mismatch === "task") scope.issueId = f.childId;
    if (mismatch === "key" || mismatch === "reason") await db.update(agentWakeupRequests).set(mismatch === "key"
      ? { idempotencyKey: `issue-stop-relay:${f.childId}:cancelled` } : { reason: "issue_status_changed" })
      .where(eq(agentWakeupRequests.id, wake!.id));
    expect(await read()).toEqual({ kind: "unresolved" });
  });

  async function dispatch(f: RelayFixture) {
    for (let i = 0; i < 2; i++) {
      const worker = heartbeatService(db);
      await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
      await worker.resumeQueuedRunsForAgent(f.companyId, f.parentAgentId);
      await worker.drainActiveRunExecutions();
    }
  }

  it.each(["agent", "task"])("does not mistake a dispatch on a different %s for this relay", async mismatch => {
    const f = await seedRelayFixture();
    await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 3_600_000) }).where(eq(issues.id, f.parentId));
    await request(routeApp(f.boardActor)).patch(`/api/issues/${f.childId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect" },
    }).expect(200);
    const { comments, commentWakes } = await expectOneRelay(f, "blocked");
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, source: "automation", status: "completed",
      agentId: mismatch === "agent" ? f.childAgentId : f.parentAgentId, reason: "issue_commented",
      requestedByActorType: "system", requestedByActorId: `native-status-wake-dispatch:${commentWakes[0]!.id}`,
      payload: { issueId: mismatch === "task" ? f.childId : f.parentId },
    });
    await dispatch(f);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId)))
      .toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentId: comments[0]!.id } }]);
  });

  it("delivers to a new parent even after the previous parent received the same stop", async () => {
    const f = await seedRelayFixture();
    const app = routeApp(f.boardActor);
    const child = `/api/issues/${f.childId}`;
    const next = randomUUID();
    const monitorNextCheckAt = new Date(Date.now() + 3_600_000);
    await db.update(issues).set({ monitorNextCheckAt }).where(eq(issues.id, f.parentId));
    await db.insert(issues).values({ id: next, companyId: f.companyId, assigneeAgentId: f.parentAgentId,
      title: "Next parent", status: "in_progress", monitorNextCheckAt });
    const stop = { status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect" } };
    for (const parentId of [f.parentId, next]) {
      if (parentId === next) {
        await request(app).patch(child).send({ status: "in_progress" }).expect(200);
        await request(app).patch(child).send({ parentId: next }).expect(200);
      }
      await request(app).patch(child).send(stop).expect(200);
      await dispatch(f);
      const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, parentId));
      expect(comments).toHaveLength(1);
      const turns = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, parentId));
      expect(turns).toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentId: comments[0]!.id } }]);
    }
  });

  it("checks out a person's queued request even when the last comment is the real stop notice", async () => {
    const f = await seedRelayFixture();
    const app = routeApp(f.boardActor);
    const task = `/api/issues/${f.parentId}`;
    await db.update(issues).set({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the request" },
      monitorNextCheckAt: new Date(Date.now() + 3_600_000) })
      .where(eq(issues.id, f.parentId));
    await request(app).patch(`/api/issues/${f.childId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect" },
    }).expect(200);
    const { commentWakes: [intent], comments: [notice] } = await expectOneRelay(f, "blocked");
    const worker = heartbeatService(db);
    closeProcessRunAdmission();
    let orderedCommentIds: string[];
    try {
      await worker.dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
      // A plug-in relays the person's request while the notice is queued.
      const person = await issueService(db).addComment(f.parentId, "Review the next step", { userId: f.boardActor.userId });
      await worker.wakeup(f.parentAgentId, {
        source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: person.authorUserId!,
        payload: { issueId: f.parentId, commentId: person.id, mutation: "comment" },
        contextSnapshot: { issueId: f.parentId, taskId: f.parentId, sourceCommentId: person.id,
          wakeCommentId: person.id, wakeReason: "issue_commented", source: "plugin:inbox" },
      });
      orderedCommentIds = [person.id, notice!.id];
      const { body } = await request(app).get(`${task}/queued-comments`).expect(200);
      // Reordering puts the genuine stop id back in the trigger slot. It
      // must not hide the other input when the server claims this batch.
      await request(app).put(`${task}/queued-comments/order`).send({
        queueId: body.queueId, revision: body.revision, orderedCommentIds,
      }).expect(200);
    } finally {
      resetProcessRunAdmissionForTests();
    }
    await worker.resumeQueuedRunsForAgent(f.companyId, f.parentAgentId);
    await worker.drainActiveRunExecutions();
    const turns = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId));
    expect(turns).toMatchObject([{ status: "succeeded", contextSnapshot: { stopRelay: true,
      nativeStatusWakeIntentId: intent!.id, wakeCommentId: notice!.id, wakeCommentIds: orderedCommentIds } }]);
    expect(await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.parentId)))
      .toEqual([{ status: "in_progress" }]);
  });

  it("checks out ordinary work even when its context names a real stop intent for the same parent", async () => {
    const f = await seedRelayFixture();
    await db.update(issues).set({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for ordinary work" },
      monitorNextCheckAt: new Date(Date.now() + 3_600_000) })
      .where(eq(issues.id, f.parentId));
    await request(routeApp(f.boardActor)).patch(`/api/issues/${f.childId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect" },
    }).expect(200);
    const { commentWakes: [intent], comments: [comment] } = await expectOneRelay(f, "blocked");
    // Leave the real outbox pending. The same agent, task, comment and intent
    // id do not turn an independent wake into that intent's dispatch.
    const worker = heartbeatService(db);
    const ordinary = await worker.wakeup(f.parentAgentId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "system", requestedByActorId: "independent-comment",
      payload: { issueId: f.parentId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: f.parentId, wakeReason: "issue_commented", wakeCommentId: comment!.id,
        stopRelay: true, nativeStatusWakeIntentId: intent!.id },
    });
    await worker.resumeQueuedRunsForAgent(f.companyId, f.parentAgentId);
    await worker.drainActiveRunExecutions();
    const [turn] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ordinary!.id));
    expect(turn).toMatchObject({ status: "succeeded", contextSnapshot: { stopRelay: true, nativeStatusWakeIntentId: intent!.id } });
    expect(turn!.wakeupRequestId).not.toBe(intent!.id);
    expect(await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.parentId)))
      .toEqual([{ status: "in_progress" }]);
  });

  it.each(["native", "recovery"])("keeps a %s child made private after the stop out of the thread and first delivery", async path => {
    const f = await seedRelayFixture({ nativeRun: path === "native" });
    await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 3_600_000) }).where(eq(issues.id, f.parentId));
    if (path === "native") await commitNativeStatus(f as NativeRelayFixture, "blocked");
    else {
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.childId));
      await recoveryService(db, { enqueueWakeup: heartbeatService(db).wakeup }).escalateStrandedRecoveryIssueInPlace({
        issue: issue!, previousStatus: "in_progress", latestRun: null,
      });
    }
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: f.childId }).where(eq(issues.id, f.childId));
    const app = routeApp(f.boardActor);
    await request(app).get(`/api/issues/${f.childId}`).expect(404);
    const page = await request(app).get(`/api/issues/${f.parentId}/comments`).expect(200);
    await dispatch(f);
    const { comments, activities, wakes } = await parentRelayState(f.parentId, f.parentAgentId, f.childId);
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId));
    expect(runs.map(r => r.contextSnapshot?.wakeCommentId)).toEqual([comments[0]!.id]);
    const visible = JSON.stringify([page.body, comments, activities, wakes, runs]);
    for (const field of [f.childId, f.childIdentifier, f.childAgentId, "childStatus", "Contained child task"]) expect(visible.includes(field), field).toBe(false);
    expect(comments).toMatchObject([{ body: "A child task needs attention. Check this task's children." }]);
  });

  it("checks out a notice when a late user request is present only in the sealed first turn", async () => {
    const f = await seedRelayFixture({ nativeRun: true }) as NativeRelayFixture;
    const { companyId, parentId: issueId, parentAgentId: agentId } = f;
    const userId = f.boardActor.userId!;
    await db.update(issues).set({ status: "blocked", responsibleUserId: userId,
      unblockDescriptor: { owner: "board", action: "Wait for input" } }).where(eq(issues.id, issueId));
    await commitNativeStatus(f, "blocked");
    const worker = heartbeatService(db);
    closeProcessRunAdmission();
    try {
      await worker.dispatchPendingNativeStatusWakeups({ companyId });
      const [turn] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      const runId = turn!.id;
      await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId,
        responsibleUserId: userId, startedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(eq(agentWakeupRequests.id, turn!.wakeupRequestId!));
      const person = await issueService(db).addComment(issueId, "Go ahead now", { userId });
      await worker.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, allowRunCoalescing: false,
        payload: { issueId, commentId: person.id, mutation: "comment" } });
      expect(await claimFirstTurnQueuedInput(db, { companyId, issueId, agentId, runId })).toContain(person.id);
      const [sealed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(sealed!.contextSnapshot).toMatchObject({ wakeCommentIds: [turn!.contextSnapshot!.wakeCommentId],
        firstTurnQueuedInput: { runId, commentIds: [person.id] } });
      expect(await issueService(db).checkout(issueId, agentId, ["blocked"], runId)).toMatchObject({ status: "in_progress" });
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it.each(["native", "recovery"])("a %s notice still protects a manual block across a workspace wait", async path => {
    const f = await seedRelayFixture({ nativeRun: path === "native" });
    const unblockDescriptor = { owner: "board", action: "Wait for signature" };
    await request(routeApp(f.boardActor)).patch(`/api/issues/${f.parentId}`).send({ status: "blocked", unblockDescriptor }).expect(200);
    if (path === "native") await commitNativeStatus(f as NativeRelayFixture, "blocked");
    else {
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.childId));
      await recoveryService(db, { enqueueWakeup: heartbeatService(db).wakeup }).escalateStrandedRecoveryIssueInPlace({
        issue: issue!, previousStatus: "in_progress", latestRun: null,
      });
    }
    closeProcessRunAdmission();
    try {
      await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId: f.companyId });
      await scheduleNoticeRetry(db, f.companyId, f.parentId, "workspace_busy");
    } finally {
      resetProcessRunAdmissionForTests();
    }
    await dispatch(f);
    const turns = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId));
    expect(await db.select().from(issues).where(eq(issues.id, f.parentId))).toMatchObject([{ status: "blocked", unblockDescriptor }]);
    expect(turns.map(t => t.status).sort()).toEqual(["cancelled", "succeeded"]);
  });

  it.each(["native", "recovery"])("keeps a private %s stop out of a wider parent thread without an eligible recipient", async path => {
    const f = await seedRelayFixture({ nativeRun: path === "native" });
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: f.childId }).where(eq(issues.id, f.childId));
    await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, f.parentId));
    await db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.childId, relatedIssueId: f.parentId, type: "blocks" });
    if (path === "native") await commitNativeStatus(f as NativeRelayFixture, "blocked");
    else {
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.childId));
      await recoveryService(db, { enqueueWakeup: heartbeatService(db).wakeup }).escalateStrandedRecoveryIssueInPlace({
        issue: issue!, previousStatus: "in_progress", latestRun: null,
      });
    }
    expect(await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.childId))).toEqual([{ status: "blocked" }]);
    const state = await parentRelayState(f.parentId, f.parentAgentId, f.childId);
    expect([state.comments.length, state.activities.length, state.wakes.length]).toEqual([0, 0, 0]);
  });

  it.each(["open", "private"])("checks child privacy (%s) on a wider, unassigned parent without a dependency", async visibility => {
    const f = await seedRelayFixture({ nativeRun: true }) as NativeRelayFixture;
    if (visibility === "private") await db.update(issues).set({ visibility, privacyRootIssueId: f.childId }).where(eq(issues.id, f.childId));
    await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, f.parentId));
    await commitNativeStatus(f, "blocked");
    const state = await parentRelayState(f.parentId, f.parentAgentId, f.childId);
    expect(state.wakes).toEqual([]);
    if (visibility === "open") expect(state.comments).toMatchObject([{ body: "A child task needs attention. Check this task's children." }]);
    else expect([state.comments.length, state.activities.length]).toEqual([0, 0]);
  });

  it.each(["native", "last child cancelled"])("only the safe child notice reaches a wider assigned parent: %s", async path => {
    const f = await seedRelayFixture({ nativeRun: path === "native" });
    await db.update(issues).set({ visibility: "private", privacyRootIssueId: f.childId,
      createdByUserId: f.boardActor.userId }).where(eq(issues.id, f.childId));
    await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 3_600_000) }).where(eq(issues.id, f.parentId));
    if (path === "native") await commitNativeStatus(f as NativeRelayFixture, "blocked");
    else await request(routeApp(f.boardActor)).patch(`/api/issues/${f.childId}`).send({ status: "cancelled" }).expect(200);
    await dispatch(f);
    const { comments, activities, wakes } = await parentRelayState(f.parentId, f.parentAgentId, f.childId);
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId));
    expect(comments).toMatchObject([{ body: "A child task needs attention. Check this task's children." }]);
    expect(runs).toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentId: comments[0]!.id } }]);
    const visible = JSON.stringify([comments, activities, wakes, runs]);
    for (const field of [f.childId, f.childIdentifier, f.childAgentId, "childStatus", "Contained child task"]) expect(visible).not.toContain(field);
  });

  it.each(["checkout", "response_wake"])("a parent notice cannot release a manual block through %s", async path => {
    const f = await seedRelayFixture({ nativeRun: true }) as NativeRelayFixture;
    await request(routeApp(f.boardActor)).patch(`/api/issues/${f.parentId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the signed form" },
    }).expect(200);
    await commitNativeStatus(f, "blocked");
    closeProcessRunAdmission();
    try {
      await acknowledgeBlockedNotice(db, f.companyId, f.parentId, path);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  it.each(["route", "native", "recovery"])("keeps a person's unrelated parent block during a %s stop notice", async path => {
    const f = await seedRelayFixture({ nativeRun: path === "native" });
    const app = routeApp(f.boardActor);
    await request(app).patch(`/api/issues/${f.parentId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Wait until the signed form arrives" },
    }).expect(200);
    const read = async () => (await db.select().from(issues).where(eq(issues.id, f.parentId)))[0]!;
    const before = await read();
    expect(before.status).toBe("blocked");
    if (path === "native") await commitNativeStatus(f as NativeRelayFixture, "blocked");
    else if (path === "route") await request(app).patch(`/api/issues/${f.childId}`).send({
      status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect" },
    }).expect(200);
    else {
      const [child] = await db.select().from(issues).where(eq(issues.id, f.childId));
      await recoveryService(db, { enqueueWakeup: heartbeatService(db).wakeup }).escalateStrandedRecoveryIssueInPlace({
        issue: child!, previousStatus: "in_progress", latestRun: null,
      });
    }
    const { comments } = await expectOneRelay(f, "blocked", path === "route" ? "linked" : "child");
    await dispatch(f);
    const after = await read();
    expect(after).toMatchObject({ status: "blocked", statusVersion: before.statusVersion,
      unblockDescriptor: before.unblockDescriptor, blockedTransitionAt: before.blockedTransitionAt });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId)))
      .toMatchObject([{ status: "succeeded", contextSnapshot: { wakeCommentId: comments[0]!.id } }]);
  });

  it.each(["route", "native", "recovery", "parent and dependent", "last child cancelled", "last child cancelled without edge",
    "native dual", "recovery dual"])("delivers the %s stop once, even across two drains", async path => {
    const f = await seedRelayFixture({ nativeRun: path.startsWith("native") });
    // The process exits without setting a disposition. Give the parent a
    // real waiting path so unrelated disposition recovery doesn't start it.
    await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 3_600_000) }).where(eq(issues.id, f.parentId));
    const cancelled = path.startsWith("last child cancelled");
    const dependent = path === "parent and dependent" || path === "last child cancelled" || path.endsWith(" dual");
    if (dependent) await db.insert(issueRelations).values({
      companyId: f.companyId, issueId: f.childId, relatedIssueId: f.parentId, type: "blocks",
    });
    const heartbeat = heartbeatService(db);
    if (path.startsWith("native")) {
      await commitNativeStatus(f as NativeRelayFixture, "blocked");
    } else if (path.startsWith("recovery")) {
      const [child] = await db.select().from(issues).where(eq(issues.id, f.childId));
      await recoveryService(db, { enqueueWakeup: heartbeat.wakeup }).escalateStrandedRecoveryIssueInPlace({
        issue: child!, previousStatus: "in_progress", latestRun: null,
      });
    } else {
      await request(routeApp(f.boardActor)).patch(`/api/issues/${f.childId}`).send({
        ...(cancelled ? { status: "cancelled" } : {
          status: "blocked", unblockDescriptor: { owner: "board", action: "Inspect the contained child" },
        }),
      }).expect(200);
    }
    const { comments } = await expectOneRelay(f, cancelled ? "cancelled" : "blocked",
      dependent ? "dependency" : path === "native" || path === "recovery" ? "child" : "linked");
    await dispatch(f);
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, f.parentId));
    const deliveries = runs.filter(r => r.contextSnapshot?.wakeCommentId === comments[0]!.id);
    const state = await parentRelayState(f.parentId, f.parentAgentId, f.childId);
    expect(deliveries.map(r => r.status)).toEqual(["succeeded"]);
    expect(runs.map(r => r.contextSnapshot?.wakeReason)).toEqual(["issue_commented"]);
    expect(state.comments).toHaveLength(1);
    expect(new Set(state.commentWakes.map(w => w.runId))).toEqual(new Set([deliveries[0]!.id]));
  }, 60_000);

  it("RED: a low-trust child's own native status decision to blocked relays to its parent and wakes the parent's assignee", async () => {
    const fixture = await seedRelayFixture({ nativeRun: true });

    const committed = await commitNativeStatus(fixture as NativeRelayFixture, "blocked");
    expect(committed.replayed).toBe(false);
    await expectOneRelay(fixture, "blocked");

    const replayed = await commitNativeStatus(fixture as NativeRelayFixture, "blocked");
    expect(replayed.replayed).toBe(true);
    await expectOneRelay(fixture, "blocked");
  }, 60_000);

  it("RED: a low-trust child's own native status decision to cancelled relays to its parent and wakes the parent's assignee", async () => {
    const fixture = await seedRelayFixture({ nativeRun: true });

    const committed = await commitNativeStatus(fixture as NativeRelayFixture, "cancelled");
    expect(committed.replayed).toBe(false);
    await expectOneRelay(fixture, "cancelled");

    const replayed = await commitNativeStatus(fixture as NativeRelayFixture, "cancelled");
    expect(replayed.replayed).toBe(true);
    await expectOneRelay(fixture, "cancelled");
  }, 60_000);

  it("RED: a recovery move of a low-trust child to blocked relays to its parent and wakes the parent's assignee", async () => {
    const fixture = await seedRelayFixture();
    const [child] = await db
      .select()
      .from(issues)
      .where(eq(issues.id, fixture.childId));
    const recovery = recoveryService(db, {
      enqueueWakeup: heartbeatService(db).wakeup,
    });

    await recovery.escalateStrandedRecoveryIssueInPlace({
      issue: child!,
      previousStatus: "in_progress",
      latestRun: null,
    });

    const [after] = await db
      .select()
      .from(issues)
      .where(eq(issues.id, fixture.childId));
    expect(after?.status).toBe("blocked");
    await expectOneRelay(fixture, "blocked", "child");
  }, 60_000);

  it("RED: a second native block of the same child writes no second relay (the key dedupes)", async () => {
    const fixture = await seedRelayFixture({ nativeRun: true });
    const committed = await commitNativeStatus(fixture as NativeRelayFixture, "blocked");
    expect(committed.replayed).toBe(false);
    await expectOneRelay(fixture, "blocked");

    const app = routeApp(fixture.boardActor);
    const reopened = await request(app)
      .patch(`/api/issues/${fixture.childId}`)
      .send({ status: "in_progress" });
    expect(reopened.status, JSON.stringify(reopened.body)).toBe(200);
    const [child] = await db
      .select()
      .from(issues)
      .where(eq(issues.id, fixture.childId));
    expect(child?.status).toBe("in_progress");

    const contractId = randomUUID();
    const resultId = randomUUID();
    const assessmentId = randomUUID();
    const runId = randomUUID();
    await db.insert(completionContracts).values({
      id: contractId,
      companyId: fixture.companyId,
      issueId: fixture.childId,
      revision: 2,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "low-trust-stop-relay-red",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "2", objective: "Stop relay RED fixture", criteria: [] },
      canonicalSha256: `contract-${contractId}`,
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId: fixture.companyId,
      agentId: fixture.childAgentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: fixture.childId,
      completionContractId: contractId,
      completionContractSha256: `contract-${contractId}`,
      contextSnapshot: { issueId: fixture.childId },
    });
    await db.insert(nativeRunResults).values({
      id: resultId,
      companyId: fixture.companyId,
      issueId: fixture.childId,
      runId,
      completionContractId: contractId,
      serverFingerprint: `fp-${resultId}`,
      schemaStatus: "accepted",
      resultJson: {},
      canonicalSha256: `sha-${resultId}`,
    });
    await db.insert(workAssessments).values({
      id: assessmentId,
      companyId: fixture.companyId,
      issueId: fixture.childId,
      runId,
      contractId,
      resultId,
      triggerKind: "native_result",
      triggerActorCompanyId: fixture.companyId,
      priorIssueStatus: "in_progress",
      priorStatusVersion: child!.statusVersion,
      policyVersion: "low-trust-stop-relay-red",
      assessmentJson: {},
      inputDigest: `assessment-${assessmentId}`,
    });
    await db.insert(nativeRunFinalizations).values({
      runId,
      companyId: fixture.companyId,
      issueId: fixture.childId,
      phase: "arbitrating",
      resultId,
    });

    const second = await commitNativeStatus({
      ...fixture,
      runId,
      assessmentId,
      priorStatusVersion: child!.statusVersion,
      priorDecisionId: child!.lastStatusDecisionId,
    }, "blocked");
    expect(second.replayed).toBe(false);
    await expectOneRelay(fixture, "blocked");
  }, 60_000);
});
