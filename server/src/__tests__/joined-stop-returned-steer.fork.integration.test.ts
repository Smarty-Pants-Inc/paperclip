// test-budget:allow-standalone-db: One task, two people together pressing Stop on an open turn and the provider returning the second person's earlier steer.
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

describe("a second person's Stop press on a joined turn", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
    temporary = await startEmbeddedPostgresTestDatabase("joined-stop-returned-steer-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
  }, 90_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    vi.unstubAllEnvs();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  async function joinedStop({ afterPress = true }: { afterPress?: boolean } = {}) {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const owner = randomUUID(), member = randomUUID(), boot = randomUUID();
    const startedAt = new Date(Date.now() - 60_000);
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: `P${companyId.slice(0, 6)}` });
    for (const user of [owner, member]) {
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
    // B steers a message into the open turn; the provider acknowledges the steer into its queue.
    const steer = await message(member, new Date(startedAt.getTime() + 1000));
    const steerWake = await wake(steer, member, false);
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(startedAt.getTime() + 2000) })
      .where(eq(agentWakeupRequests.id, steerWake.id));
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [steer]: { queueId: steerWake.id, turnId: "turn-1", status: "acknowledged", acknowledgedAt: new Date(startedAt.getTime() + 2000).toISOString() },
    } } }).where(eq(heartbeatRuns.id, runId));
    const readRun = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    // A presses Stop first; B's press joins A's open attempt on the same turn.
    const first = await admitPersonStop(db, await readRun(), { userId: owner, pressedAt: new Date(startedAt.getTime() + 10_000).toISOString(), requestId: null });
    if (first.kind !== "turn") throw new Error(`A's Stop was not admitted: ${first.kind}`);
    const joined = await admitPersonStop(db, await readRun(), { userId: member, pressedAt: new Date(startedAt.getTime() + 20_000).toISOString(), requestId: null });
    expect(joined).toMatchObject({ kind: "turn", attemptId: first.attemptId });
    // B sends a new message after pressing Stop.
    const after = afterPress ? await message(member, new Date(startedAt.getTime() + 30_000)) : null;
    if (after) await wake(after, member, false);
    // The provider interrupted the turn; the run settles.
    await event(4, "turn.interrupted");
    setNativeExecutionActive(runId, true);
    try { await deliverOwnedPersonStops(db, [runId], boot, new AbortController().signal); }
    finally { setNativeExecutionActive(runId, false); }
    expect(await answerPersonStop(db, companyId, runId, first)).toEqual({ turnId: "turn-1" });
    // The provider hands B's unconsumed steer back after both presses.
    await settleProviderReturnedStopInput(db, await readRun(), [steer]);
    return { companyId, agentId, issueId, runId, member, owner, opening, steer, after, original, readRun };
  }

  async function settledSuccessors(f: Awaited<ReturnType<typeof joinedStop>>) {
    const session = randomUUID();
    await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
      taskKey: f.issueId, lastRunId: f.runId, sessionDisplayId: session, sessionParamsJson: { sessionId: session } });
    const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, createdByRunId: f.runId, body: "The opening is answered." }).returning();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), sessionIdAfter: session,
      resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id } })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() })
      .where(eq(agentWakeupRequests.id, f.original.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    const heartbeat = heartbeatService(db);
    for (let pass = 0; pass < 3; pass++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const successors = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.id} <> ${f.runId}`));
    return (commentId: string) => successors.filter(run =>
      Array.isArray(run.contextSnapshot?.wakeCommentIds) && run.contextSnapshot.wakeCommentIds.includes(commentId));
  }

  it("does not re-admit or run B's provider-returned steer sent before B pressed Stop", async () => {
    const f = await joinedStop({ afterPress: false });
    const current = await f.readRun();
    const wakesFor = async (commentId: string) => (await db.select().from(agentWakeupRequests).where(
      eq(agentWakeupRequests.companyId, f.companyId))).filter(row => JSON.stringify(row.payload).includes(commentId));
    expect.soft((await wakesFor(f.steer)).filter(row => ["queued", "deferred_issue_execution"].includes(row.status)),
      "B's pre-press steer must not be re-admitted to a run").toEqual([]);
    expect.soft(current.resultJson?.personStopReadmitted ?? {}, "B's pre-press steer must not be recorded as re-admitted")
      .not.toHaveProperty(f.steer);
    const runsCarrying = await settledSuccessors(f);
    expect.soft(runsCarrying(f.steer), "B's pre-press steer must not run after B pressed Stop").toEqual([]);
  }, 60_000);

  it("still runs once a message B sends after pressing Stop", async () => {
    const f = await joinedStop();
    const runsCarrying = await settledSuccessors(f);
    expect(runsCarrying(f.after!), "B's post-press message runs in one successor run").toMatchObject([{ responsibleUserId: f.member,
      contextSnapshot: { wakeCommentIds: [f.after] } }]);
  }, 60_000);
});
