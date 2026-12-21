// test-budget:allow-standalone-db: One task, joined Stop controls for a single stopper and a third person who never pressed Stop.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { admitPersonStop, answerPersonStop, deliverOwnedPersonStops } from "../services/native-runtime/native-person-stop-delivery.js";
import { settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { keepQueuedRunForPause } from "../services/pause-turn-before-cancel.js";
import { AGENT_PAUSE_STOP_REASON } from "../services/governance-pause-stop.js";

describe("joined Stop controls", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
    temporary = await startEmbeddedPostgresTestDatabase("joined-stop-controls-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
  }, 90_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    vi.unstubAllEnvs();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  async function harness({ users }: { users: "single" | "third" }) {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const owner = randomUUID(), member = randomUUID(), third = users === "third" ? randomUUID() : null;
    const boot = randomUUID();
    const startedAt = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: `P${companyId.slice(0, 6)}` });
    const people: string[] = third ? [owner, member, third] : [owner, member];
    for (const user of people) {
      await db.insert(authUsers).values({ id: user, name: user, email: `${user}@example.test`, createdAt: startedAt, updatedAt: startedAt });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active",
        membershipRole: user === owner ? "owner" : "member" });
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "running", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: member });
    const message = async (user: string, at: Date) => {
      const id = randomUUID();
      await db.insert(issueComments).values({ id, companyId, issueId, authorType: "user", authorUserId: user, body: `Message ${id}`,
        createdAt: at, updatedAt: at });
      return id;
    };
    const context = (id: string) => ({ issueId, taskId: issueId, commentId: id, wakeCommentId: id, wakeCommentIds: [id], wakeReason: "issue_commented" });
    const opening = await message(owner, new Date(startedAt.getTime() - 1000));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue",
      status: "running", startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt, invocationSource: "automation", responsibleUserId: member,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } }, contextSnapshot: context(opening) });
    const wake = async (id: string, user: string, claimed: boolean) => (await db.insert(agentWakeupRequests).values({ companyId, agentId,
      source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: user,
      status: claimed ? "claimed" : "deferred_issue_execution", runId: claimed ? runId : null,
      payload: { issueId, commentId: id, mutation: "comment", _paperclipWakeContext: context(id) } }).returning())[0]!;
    const original = await wake(opening, owner, true);
    await db.update(heartbeatRuns).set({ wakeupRequestId: original.id }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, controllerBootId: boot, controllerGeneration: 1,
      leaseExpiresAt: new Date(Date.now() + 120_000), leaseOwner: "owner", phase: "observed" });
    const event = (seq: number, eventType: string) => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType,
      payload: { prpEvent: { turnId: "turn-1" } } });
    await event(1, "turn.started");
    const steer = async (user: string, offset: number, queueId?: string) => {
      const id = await message(user, new Date(startedAt.getTime() + offset));
      const steerWake = await wake(id, user, false);
      await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(startedAt.getTime() + offset + 500) })
        .where(eq(agentWakeupRequests.id, steerWake.id));
      return { id, receipt: { queueId: queueId ?? steerWake.id, turnId: "turn-1", status: "acknowledged",
        acknowledgedAt: new Date(startedAt.getTime() + offset + 500).toISOString() } };
    };
    const readRun = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    const press = async (user: string, offset: number) => {
      const admitted = await admitPersonStop(db, await readRun(), { userId: user,
        pressedAt: new Date(startedAt.getTime() + offset).toISOString(), requestId: null });
      if (admitted.kind !== "turn") throw new Error(`Stop was not admitted: ${admitted.kind}`);
      return admitted;
    };
    const interruptAndAcknowledge = async (admitted: Awaited<ReturnType<typeof press>>) => {
      await event(4, "turn.interrupted");
      setNativeExecutionActive(runId, true);
      try { await deliverOwnedPersonStops(db, [runId], boot, new AbortController().signal); }
      finally { setNativeExecutionActive(runId, false); }
      expect(await answerPersonStop(db, companyId, runId, admitted)).toEqual({ turnId: "turn-1" });
    };
    const settleSuccessors = async () => {
      const session = randomUUID();
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner",
        taskKey: issueId, lastRunId: runId, sessionDisplayId: session, sessionParamsJson: { sessionId: session } });
      const [reply] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent",
        authorAgentId: agentId, createdByRunId: runId, body: "The opening is answered." }).returning();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), sessionIdAfter: session,
        resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id } })}::jsonb` })
        .where(eq(heartbeatRuns.id, runId));
      await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
        .where(eq(nativeRunFinalizations.runId, runId));
      await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
        .where(eq(agentWakeupRequests.id, original.id));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
      const heartbeat = heartbeatService(db);
      for (let pass = 0; pass < 3; pass++) await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      const successors = await db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.id} <> ${runId}`));
      return (commentId: string) => successors.filter(run =>
        Array.isArray(run.contextSnapshot?.wakeCommentIds) && run.contextSnapshot.wakeCommentIds.includes(commentId));
    };
    return { companyId, agentId, issueId, runId, owner, member, third, original, steer, readRun, press,
      interruptAndAcknowledge, settleSuccessors, event: (seq: number, type: string) => event(seq, type) };
  }

  it("keeps a single stopper's own earlier message returned and admits another person's earlier steer", async () => {
    const f = await harness({ users: "single" });
    const ownEarlier = await f.steer(f.owner, 1000);
    const otherEarlier = await f.steer(f.member, 1500);
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [ownEarlier.id]: ownEarlier.receipt, [otherEarlier.id]: otherEarlier.receipt,
    } } }).where(eq(heartbeatRuns.id, f.runId));
    const admitted = await f.press(f.owner, 10_000);
    await f.interruptAndAcknowledge(admitted);
    await settleProviderReturnedStopInput(db, await f.readRun(), [ownEarlier.id, otherEarlier.id]);
    const current = await f.readRun();
    const returned = (current.resultJson as { personStop?: { returned?: string[] } }).personStop?.returned ?? [];
    expect(returned).toContain(ownEarlier.id);
    expect(returned).not.toContain(otherEarlier.id);
    expect(current.resultJson?.personStopReadmitted).toHaveProperty(otherEarlier.id);
    expect(current.resultJson?.personStopReadmitted).not.toHaveProperty(ownEarlier.id);
    const runsCarrying = await f.settleSuccessors();
    expect(runsCarrying(ownEarlier.id)).toEqual([]);
    expect(runsCarrying(otherEarlier.id)).toMatchObject([{ responsibleUserId: f.member,
      contextSnapshot: { wakeCommentIds: [otherEarlier.id] } }]);
  }, 60_000);

  it("keeps a third person's steer when two other people pressed Stop together", async () => {
    const f = await harness({ users: "third" });
    const bEarlier = await f.steer(f.member, 1000);
    const cEarlier = await f.steer(f.third!, 1500);
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [bEarlier.id]: bEarlier.receipt, [cEarlier.id]: cEarlier.receipt,
    } } }).where(eq(heartbeatRuns.id, f.runId));
    const first = await f.press(f.owner, 10_000);
    const joined = await f.press(f.member, 20_000);
    expect(joined).toMatchObject({ kind: "turn", attemptId: first.attemptId });
    await f.interruptAndAcknowledge(first);
    await settleProviderReturnedStopInput(db, await f.readRun(), [bEarlier.id, cEarlier.id]);
    const current = await f.readRun();
    const returned = (current.resultJson as { personStop?: { returned?: string[] } }).personStop?.returned ?? [];
    expect(returned).toContain(bEarlier.id);
    expect(returned).not.toContain(cEarlier.id);
    expect(current.resultJson?.personStopReadmitted).toHaveProperty(cEarlier.id);
    expect(current.resultJson?.personStopReadmitted).not.toHaveProperty(bEarlier.id);
    const runsCarrying = await f.settleSuccessors();
    expect(runsCarrying(bEarlier.id)).toEqual([]);
    expect(runsCarrying(cEarlier.id)).toMatchObject([{ responsibleUserId: f.third,
      contextSnapshot: { wakeCommentIds: [cEarlier.id] } }]);
  }, 60_000);

  it("a manual pause keeps a non-stopper's promoted message but not a joined stopper's", async () => {
    const f = await harness({ users: "third" });
    await db.update(agents).set({ lifecycleState: "paused", lifecycleHolds: ["manual"], status: "paused" })
      .where(eq(agents.id, f.agentId));
    const priorId = randomUUID(), attemptId = randomUUID(), pressedA = new Date(Date.now() - 20_000).toISOString();
    const pressedB = new Date(Date.now() - 10_000).toISOString();
    await db.insert(heartbeatRuns).values({ id: priorId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      nativeIssueId: f.issueId, status: "succeeded", startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(),
      resultJson: { personStop: { requestedAt: pressedA, userId: f.owner }, personStopAttempts: [
        { companyId: f.companyId, turnId: "turn-1", attemptId, state: "acknowledged" }], personStopPresses: [
        { pressId: randomUUID(), userId: f.owner, pressedAt: pressedA, requestId: null, target: "turn", attemptId },
        { pressId: randomUUID(), userId: f.member, pressedAt: pressedB, requestId: null, target: "turn", attemptId }] } });
    const promoted = async (author: string) => {
      const messageId = randomUUID(), wakeId = randomUUID(), successorId = randomUUID();
      const now = new Date();
      await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
        authorUserId: author, body: "A promoted message.", createdAt: now, updatedAt: now });
      await db.insert(heartbeatRuns).values({ id: successorId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
        nativeIssueId: f.issueId, status: "queued", runtimeMode: "native", invocationSource: "issue",
        contextSnapshot: { issueId: f.issueId, wakeCommentId: messageId, wakeCommentIds: [messageId], wakeReason: "issue_commented" } });
      await db.insert(agentWakeupRequests).values({ id: wakeId, companyId: f.companyId, agentId: f.agentId, source: "issue",
        triggerDetail: "comment", reason: "issue_execution_promoted", status: "queued", runId: successorId,
        requestedByActorType: "user", requestedByActorId: author, payload: { issueId: f.issueId, commentId: messageId,
          promotedAfterPersonStopRunId: priorId, _paperclipWakeContext: { issueId: f.issueId, wakeCommentId: messageId,
            wakeCommentIds: [messageId], wakeReason: "issue_commented" } } });
      await db.update(heartbeatRuns).set({ wakeupRequestId: wakeId }).where(eq(heartbeatRuns.id, successorId));
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ||
        jsonb_build_object('personStopReadmitted', coalesce(${heartbeatRuns.resultJson}->'personStopReadmitted', '{}'::jsonb) ||
          ${JSON.stringify({ [messageId]: wakeId })}::jsonb)` }).where(eq(heartbeatRuns.id, priorId));
      await db.update(issues).set({ executionRunId: successorId }).where(eq(issues.id, f.issueId));
      return { successorId };
    };
    const joinedStopper = await promoted(f.member);
    expect(await keepQueuedRunForPause(db, joinedStopper.successorId, AGENT_PAUSE_STOP_REASON),
      "a joined stopper's own promoted message is not kept").toBe(false);
    const thirdPerson = await promoted(f.third!);
    expect(await keepQueuedRunForPause(db, thirdPerson.successorId, AGENT_PAUSE_STOP_REASON),
      "a person who never pressed Stop keeps their promoted message").toBe(true);
  }, 60_000);
});
