import { randomUUID } from "node:crypto";
import { and, eq, isNull, ne, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { describe, expect, it, vi } from "vitest";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { readBoardQueuedComments } from "../modules/wake-queue/index.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { nativeRestartFixture } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

// Holds the Resume's run before provider work, so the test reads which input it took.
const dispatch = vi.hoisted(() => ({ gate: undefined as Promise<void> | undefined }));
vi.mock("../services/budget-reservations.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/budget-reservations.js")>();
  return { ...actual, reserveRunBudget: async (...args: Parameters<typeof actual.reserveRunBudget>) => {
    await dispatch.gate;
    return actual.reserveRunBudget(...args);
  } };
});

const support = await getRecoveryPostgresSupport({});
type Db = ReturnType<typeof createDb>;

function nativeBackend(): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
  return () => ({
    descriptor: async () => ({ kind: "mock", name: "manual-pause-returned-input", version: "1", capabilities,
      runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }),
    openSession: async () => { throw new Error("test ends before provider work"); },
    recoverSession: async () => { throw new Error("test ends before provider work"); },
  });
}

// tracker #25601: a manual Pause of a pi_rpc turn interrupts it with Stop's interrupt, so Pi hands
// back the person's steered messages (provider notice pi_stop_returned_input). Pause is not Stop:
// the run carries pauseStop and pauseTurnStop, never personStop, and those messages must still be
// answered once after Resume.
describe.skipIf(!support.supported)("manual Pause: Pi's returned person input", () => {
  const fixture = nativeRestartFixture({});

  async function seedTask(db: Db, resultJson: (stop: { at: Date; userId: string }) => Record<string, unknown>) {
    const { companyId, agentId } = fixture.current;
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board user", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.update(agents).set({ status: "running", adapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" } }).where(eq(agents.id, agentId));
    const [issue] = await db.insert(issues).values({ companyId, title: "Paused with steered input", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId }).returning();
    const steered = new Date(Date.now() - 60_000);
    const [m1, m2] = await db.insert(issueComments).values([
      { companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "M1", createdAt: steered, updatedAt: steered },
      { companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "M2",
        createdAt: new Date(steered.getTime() + 1_000), updatedAt: new Date(steered.getTime() + 1_000) },
    ]).returning();
    const stoppedAt = new Date(steered.getTime() + 2_000);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issue!.id, issueId: issue!.id, invocationSource: "assignment", triggerDetail: "system",
      responsibleUserId: userId, contextSnapshot: { issueId: issue!.id },
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      resultJson: resultJson({ at: stoppedAt, userId }) }).returning();
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issue!.id));
    return { companyId, agentId, userId, issue: issue!, run: run!, m1: m1!, m2: m2!, stoppedAt };
  }

  const pausedTurn = () => ({ pauseStop: { holds: ["manual"], companyPauseReason: null },
    pauseTurnStop: { requestedAt: new Date().toISOString() } });

  async function wakesFor(db: Db, issueId: string) {
    return (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, fixture.current.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))).map(wake => ({ ...wake,
      commentIds: queuedCommentIdsFromWakePayload(wake.payload) }));
  }

  // Caught RED R1: fails on fix-line a97347bf (base failure recorded at tracker #25601 c7687998800).
  it("re-admits each returned person comment exactly once as a deferred wake", async () => {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 4 });
    try {
      const { issue, run, userId, m1, m2 } = await seedTask(db, pausedTurn);
      await settleProviderReturnedStopInput(db, run, [m1.id, m2.id]);
      const wakes = await wakesFor(db, issue.id);
      for (const comment of [m1, m2]) {
        expect(wakes.filter(wake => wake.status === "deferred_issue_execution" && wake.commentIds.includes(comment.id)))
          .toHaveLength(1);
      }
      // Both wait, in order, as one message the paused agent refused (Resume sends it).
      expect(wakes.map(wake => ({ ids: wake.commentIds, key: wake.idempotencyKey, actor: wake.requestedByActorId,
        wait: (wake.payload?.executionWait as { reason?: string } | undefined)?.reason })))
        .toEqual([{ ids: [m1.id, m2.id], key: `pause-returned:${run.id}:${m1.id}`, actor: userId, wait: "agent.not_invokable" }]);
      const [after] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      // Pause is not Stop: nothing goes back to the composer.
      expect(after?.resultJson).not.toHaveProperty("personStop");

      // A replayed notice re-admits nothing more.
      const [replayed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      await settleProviderReturnedStopInput(db, replayed!, [m1.id, m2.id]);
      expect(await wakesFor(db, issue.id)).toHaveLength(1);
    } finally {
      await db.$client.end();
    }
  }, 90_000);

  /** The take: M1 and M2 were steered into the turn a manual Pause stopped, and Pi handed them
   * back; the pause landed; M3 was sent while paused (the product saves it). */
  async function pausedWithReturnedInput(db: Db, heartbeat: ReturnType<typeof heartbeatService>) {
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    const task = await seedTask(db, pausedTurn);
    const { companyId, agentId, userId, issue, run, m1, m2 } = task;
    await settleProviderReturnedStopInput(db, run, [m1.id, m2.id]);
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(), resultJson: sql`${heartbeatRuns.resultJson}
      || ${JSON.stringify({ cancellation: { reason: "Agent lifecycle stop requested", source: "control_plane", expected: true,
        initiator: { type: "system" } } })}::jsonb` }).where(eq(heartbeatRuns.id, run.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issue.id));
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    const [m3] = await db.insert(issueComments).values({ companyId, issueId: issue.id, authorType: "user",
      authorUserId: userId, body: "M3" }).returning();
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId: issue.id, commentId: m3!.id },
      contextSnapshot: { issueId: issue.id, taskKey: issue.id, wakeCommentId: m3!.id } }).catch(() => null);
    expect((await wakesFor(db, issue.id)).filter(wake => wake.commentIds.includes(m3!.id))).toHaveLength(1);
    return { ...task, m3: m3! };
  }

  async function withHeartbeat(body: (db: Db, heartbeat: ReturnType<typeof heartbeatService>) => Promise<void>) {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: nativeBackend() });
    let release!: () => void;
    dispatch.gate = new Promise<void>(resolve => { release = resolve; });
    try {
      await body(db, heartbeat);
    } finally {
      release();
      dispatch.gate = undefined;
      await heartbeat.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
  }

  // Caught RED R2: fails on fix-line a97347bf (base failure recorded at tracker #25601 c7687998800).
  it("shows the returned messages as held for Resume while paused, never as gone", () => withHeartbeat(async (db, heartbeat) => {
    const { userId, issue, m1, m2 } = await pausedWithReturnedInput(db, heartbeat);
    const [paused] = await db.select().from(issues).where(eq(issues.id, issue.id));
    // The page's queue (GET /issues/:id/queued-comments) for the paused task.
    const board = await readBoardQueuedComments({ executor: db, issue: paused!, activeRun: null,
      actor: { actorType: "user", actorId: userId } as Parameters<typeof readBoardQueuedComments>[0]["actor"] });
    expect(board).toMatchObject({ state: "deferred", executionWait: { reason: "agent.not_invokable" } });
    expect(board.entries.map(entry => entry.comment.id)).toEqual([m1.id, m2.id]);
  }), 90_000);

  // Exactly once: after Resume one run answers M1, M2 and M3, each once, and no saved wake is
  // left that would answer any of them again (a second Resume pass starts nothing).
  // Caught RED R3: fails on fix-line a97347bf (base failure recorded at tracker #25601 c7687998800).
  it("Resume answers each returned message exactly once, together with what was sent while paused", () => withHeartbeat(async (db, heartbeat) => {
    const { companyId, agentId, issue, run, m1, m2, m3 } = await pausedWithReturnedInput(db, heartbeat);
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    const answering = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      ne(heartbeatRuns.id, run.id), isNull(heartbeatRuns.retryOfRunId),
      sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issue.id}`));
    expect(answering).toHaveLength(1);
    expect(queuedCommentIdsFromRunContext(answering[0]!.contextSnapshot)).toEqual([m1.id, m2.id, m3.id]);
    const left = (await wakesFor(db, issue.id)).filter(wake => !wake.runId && ["queued", "deferred_issue_execution"].includes(wake.status));
    expect(left.flatMap(wake => wake.commentIds)).toEqual([]);
  }), 90_000);
});
