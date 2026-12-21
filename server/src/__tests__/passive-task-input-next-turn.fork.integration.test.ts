// A person's passive input receipt parked by a failed Pi setup on a non-chat task
// must be taken and retired by the author's next real turn, not stay deferred
// after both bodies were already delivered through history.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { describe, expect, it } from "vitest";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../vendor/paperclip-runner/testing.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

const support = await getRecoveryPostgresSupport({});

function nativeBackend(
  db: ReturnType<typeof createDb>,
  turnSubmissions: string[],
): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    const result = {
      ...CONTROL_PLANE_CONFORMANCE_RESULT,
      completionClaim: {
        ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim,
        contractRevision: execution.completionContract.contract.revision,
        criteria: execution.completionContract.contract.criteria.map(criterion => ({
          criterionId: criterion.id,
          status: "satisfied" as const,
          evidenceRefs: ["event:2"],
        })),
      },
    };
    let identity: NativeRunIdentity;
    let sourceInstanceId: string;
    let activeTurnId: string | null = null;
    const turn = Promise.withResolvers<string>();
    const capabilities = {
      resume: true,
      typedEvents: true,
      steering: false,
      interruption: true,
      structuredResult: true,
    };
    const session: NativeSession = {
      identity: () => identity,
      capabilities: async () => capabilities,
      attachRun: async input => { identity = input.identity; },
      steer: async () => {},
      interrupt: async () => {},
      startTurn: async () => {
        turnSubmissions.push(identity.runId);
        const turnId = randomUUID();
        activeTurnId = turnId;
        turn.resolve(turnId);
        return { turnId };
      },
      async *events() {
        const turnId = await turn.promise;
        const event = (
          sourceSeq: number,
          eventType: PrpEvent["eventType"],
          payload: Record<string, unknown>,
        ): PrpEvent => ({
          schema: "paperclip.prp.event.v1",
          sourceKind: "runner",
          sourceInstanceId,
          sourceEventId: `${sourceInstanceId}:${identity.runId}:${sourceSeq}`,
          sourceSeq,
          runId: identity.runId,
          normalizedSessionId: identity.sessionId,
          turnId,
          schemaVersion: 1,
          priority: 0,
          emittedAt: new Date().toISOString(),
          eventType,
          payload,
        });
        yield event(1, "turn.started", {});
        yield event(2, "item.completed", { kind: "agentMessage", channel: "final", text: "Done." });
        activeTurnId = null;
        yield event(3, "turn.completed", { status: "completed" });
      },
      result: async () => ({ result, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: activeTurnId ?? randomUUID() }),
      snapshot: async () => ({
        backendKind: "mock",
        sessionId: "passive-task-session",
        identity,
        providerSessionId: "passive-task-provider-session",
        cursor: null,
        activeTurnId,
        pendingRuntimeRequests: [],
        lineage: [],
      }),
      close: async () => {},
    };
    return {
      descriptor: async () => {
        const [run] = await db.select({ runnerInstanceId: heartbeatRuns.runnerInstanceId })
          .from(heartbeatRuns).where(eq(heartbeatRuns.id, execution.binding.runId));
        if (!run?.runnerInstanceId) throw new Error("Normal native admission did not persist a runner identity");
        sourceInstanceId = run.runnerInstanceId;
        return {
          kind: "mock",
          name: "passive-task-input",
          version: "1",
          capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" },
        };
      },
      openSession: async input => { identity = input.identity; return session; },
      recoverSession: async snapshot => { identity = snapshot.identity; return { recovered: true, session }; },
    };
  };
}


function runInputCommentIds(run: typeof heartbeatRuns.$inferSelect): string[] {
  const context = run.contextSnapshot ?? {};
  return [...new Set([
    ...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds.filter((id): id is string => typeof id === "string") : []),
    ...(Array.isArray(context.queuedCommentIds) ? context.queuedCommentIds.filter((id): id is string => typeof id === "string") : []),
    ...(typeof context.wakeCommentId === "string" ? [context.wakeCommentId] : []),
  ])];
}

describe.skipIf(!support.supported)("a failed Pi task setup's passive input is retired by the next turn", () => {
  const fixture = nativeRestartFixture({});
  let turnSubmissions: string[] = [];

  async function setupTask(db: ReturnType<typeof createDb>, body: string, parkedAuthor = "board", nextAuthor = "board") {
    const { companyId, agentId } = fixture.current;
    for (const author of new Set([parkedAuthor, nextAuthor])) {
      await db.insert(authUsers).values({
        id: author,
        name: author,
        email: `${author}@example.invalid`,
        createdAt: new Date(),
        updatedAt: new Date(),
      }).onConflictDoNothing();
      await db.insert(companyMemberships).values({
        companyId,
        principalType: "user",
        principalId: author,
        membershipRole: "owner",
        status: "active",
      }).onConflictDoNothing();
    }
    await db.update(agents).set({
      status: "active",
      adapterConfig: { provider: "pi_rpc", model: "openai/gpt-5" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } },
    }).where(eq(agents.id, agentId));
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    const [issue] = await db.insert(issues).values({
      companyId,
      identifier: `PT-${randomUUID().slice(0, 8)}`,
      title: "Passive task input",
      status: "in_progress",
      assigneeAgentId: agentId,
      responsibleUserId: nextAuthor,
    }).returning();
    const issueId = issue!.id;
    // A failed setup on this task left the person's first comment parked as a
    // passive receipt instead of a run.
    const [first] = await db.insert(issueComments).values({
      companyId,
      issueId,
      authorType: "user",
      authorUserId: parkedAuthor,
      body,
    }).returning();
    const sourceRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: sourceRunId,
      companyId,
      agentId,
      issueId,
      nativeIssueId: issueId,
      runtimeMode: "native",
      status: "failed",
      invocationSource: "automation",
      responsibleUserId: parkedAuthor,
      contextSnapshot: { issueId, wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: first!.id, wakeCommentIds: [first!.id] },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    });
    await requeueNativePreDispatchInput(db, { companyId, id: sourceRunId });
    const [receipt] = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${sourceRunId}`),
    ));
    expect(receipt).toMatchObject({
      status: "deferred_issue_execution",
      payload: { preDispatchInputOnly: true, preDispatchSourceRunId: sourceRunId },
    });
    return { companyId, agentId, issueId, firstCommentId: first!.id, receiptId: receipt!.id };
  }

  async function nextTurnThroughRoute(
    db: ReturnType<typeof createDb>,
    heartbeat: ReturnType<typeof heartbeatService>,
    f: Awaited<ReturnType<typeof setupTask>>,
    body: string,
  ) {
    // Keep the route's own heartbeat from dispatching the queued run before
    // this test's worker (with the fake Pi backend) can claim it.
    const [holderIssue] = await db.insert(issues).values({
      companyId: f.companyId,
      identifier: `PT-${randomUUID().slice(0, 8)}`,
      title: "Slot holder",
      status: "in_progress",
      assigneeAgentId: f.agentId,
    }).returning();
    const [holder] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId,
      agentId: f.agentId,
      issueId: holderIssue!.id,
      nativeIssueId: holderIssue!.id,
      status: "running",
      runtimeMode: "native",
      startedAt: new Date(),
      contextSnapshot: { issueId: holderIssue!.id },
    }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId: "board" } as never;
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const response = await request(app)
      .post(`/api/issues/${f.issueId}/comments`)
      .send({ body });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const commentId = response.body.id as string;
    await waitForCondition("the route's next turn to be queued", async () => {
      const [queued] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.agentId, f.agentId),
        eq(heartbeatRuns.status, "queued"),
        sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${f.issueId}`,
      ));
      return Boolean(queued);
    });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, holder!.id));
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await waitForCondition("the author's next turn to settle", () => heartbeat.getTaskDrainStatus().quiescent);
    const runs = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.agentId, f.agentId),
      sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${f.issueId}`,
    ));
    const nextRun = runs.find(runRow => runRow.id !== holder!.id && runRow.status === "succeeded");
    expect(nextRun, JSON.stringify(runs)).toBeDefined();
    expect(turnSubmissions).toContain(nextRun!.id);
    return { commentId, run: nextRun! };
  }

  it("takes and retires the author's parked receipt on the next real turn", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    turnSubmissions = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: nativeBackend(db, turnSubmissions) });
    const f = await setupTask(db, "First, parked note");
    const next = await nextTurnThroughRoute(db, heartbeat, f, "Second, ordinary note");
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.receiptId));
    expect(receipt.status).not.toBe("deferred_issue_execution");
    expect(receipt.finishedAt).not.toBeNull();
    expect(next.run.contextSnapshot?.parkedInputTaken).toMatchObject({
      runId: next.run.id,
      commentIds: [f.firstCommentId],
    });
    expect(runInputCommentIds(next.run)).toEqual(expect.arrayContaining([
      f.firstCommentId,
      next.commentId,
    ]));
  });

  it("keeps the fast path on a task with no parked input", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    turnSubmissions = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: nativeBackend(db, turnSubmissions) });
    const f = await setupTask(db, "Nothing parked");
    // Retire this task's receipt so the control has no passive input at all.
    await db.update(agentWakeupRequests).set({ status: "skipped", finishedAt: new Date() })
      .where(eq(agentWakeupRequests.id, f.receiptId));
    const next = await nextTurnThroughRoute(db, heartbeat, f, "Only message");
    expect(next.run.contextSnapshot?.parkedInputTaken).toBeUndefined();
    expect(runInputCommentIds(next.run)).toEqual([next.commentId]);
  });

  it("does not take a different author's parked receipt", async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    turnSubmissions = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: nativeBackend(db, turnSubmissions) });
    const f = await setupTask(db, "Someone else's parked note", "other-person", "board");
    const next = await nextTurnThroughRoute(db, heartbeat, f, "Board's ordinary note");
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.receiptId));
    expect(receipt).toMatchObject({ status: "deferred_issue_execution" });
    expect(next.run.contextSnapshot?.parkedInputTaken).toBeUndefined();
    expect(runInputCommentIds(next.run)).not.toContain(f.firstCommentId);
    expect(runInputCommentIds(next.run)).toContain(next.commentId);
  });
});
