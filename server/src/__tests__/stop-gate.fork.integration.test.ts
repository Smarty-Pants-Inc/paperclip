import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, budgetPolicies, companies, companyMemberships, costEvents, createDb, authUsers, heartbeatRuns, issueRecoveryActions,
  issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { readStopGate } from "../services/recovery/stop-gate.js";

/** Fork: a task stopped by its budget and one stopped by a paused agent used to leave the same record
 * (`stranded_assigned_issue`), so no reader could tell a money decision from a stop an agent may heal. */
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a stopped task's record names the gate that stopped it", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService> | undefined;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("stop-gate-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterEach(async () => {
    await heartbeat?.drainActiveRunExecutions(); heartbeat = undefined;
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies cascade`);
    });
  });
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  async function assignedTask(agentStatus: "idle" | "paused" = "idle") {
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Stop gate",
      issuePrefix: `S${companyId.replaceAll("-", "").slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: agentStatus, role: "engineer",
      adapterType: "process", adapterConfig: { command: "true" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Assigned", status: "todo", assigneeAgentId: agentId,
      responsibleUserId: userId });
    return { companyId, userId, agentId, issueId };
  }
  async function spendTheBudget(f: { companyId: string; agentId: string; issueId: string }) {
    await db.insert(budgetPolicies).values({ companyId: f.companyId, scopeType: "agent", scopeId: f.agentId,
      metric: "billed_cents", windowKind: "calendar_month_utc", amount: 1, hardStopEnabled: true, isActive: true });
    await db.insert(costEvents).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, provider: "test",
      biller: "test", billingType: "tokens", model: "test-model", costCents: 1, occurredAt: new Date() });
  }
  async function sweep(f: { companyId: string; issueId: string }) {
    heartbeat = heartbeatService(db);
    await heartbeat.reconcileStrandedAssignedIssues();
    const rows = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    expect(rows).toHaveLength(1);
    return rows[0]!;
  }

  it("says budget when the budget is used up", async () => {
    const f = await assignedTask();
    await spendTheBudget(f);
    const action = await sweep(f);
    // The cause stays what its other readers match on.
    expect(action).toMatchObject({ ownerType: "board", cause: "stranded_assigned_issue" });
    expect(readStopGate(action.evidence)).toBe("budget");
  });

  it("says budget when the used-up budget has also paused the agent", async () => {
    const f = await assignedTask();
    await spendTheBudget(f);
    await db.update(agents).set({ status: "paused", pauseReason: "budget", pausedAt: new Date(), lifecycleHolds: ["budget"] }).where(eq(agents.id, f.agentId));
    const action = await sweep(f);
    expect(action).toMatchObject({ ownerType: "board", cause: "stranded_assigned_issue" });
    expect(readStopGate(action.evidence)).toBe("budget");
  });

  it("says budget when only the hold on the agent still tells of it", async () => {
    const f = await assignedTask();
    await db.update(agents).set({ status: "paused", pauseReason: "budget", pausedAt: new Date(), lifecycleHolds: ["budget"] })
      .where(eq(agents.id, f.agentId));
    expect(readStopGate((await sweep(f)).evidence)).toBe("budget");
  });

  it("says the agent cannot run when the agent is paused", async () => {
    const f = await assignedTask("paused");
    const action = await sweep(f);
    expect(action).toMatchObject({ ownerType: "board", cause: "stranded_assigned_issue" });
    expect(readStopGate(action.evidence)).toBe("agent_not_invokable");
  });

  it.each([
    { stop: "is paused before its first run", ranBefore: false, holds: ["manual"], gate: "agent_not_invokable" },
    { stop: "is paused after a run without a verdict", ranBefore: true, holds: ["manual"], gate: "agent_not_invokable" },
    { stop: "has used up its budget", ranBefore: false, holds: ["budget"], gate: "budget" },
  ])("names the gate of a review whose reviewer $stop", async ({ ranBefore, holds, gate }) => {
    const f = await assignedTask();
    const reviewerId = randomUUID(), stageId = randomUUID();
    await db.insert(agents).values({ id: reviewerId, companyId: f.companyId, name: "Reviewer", role: "engineer", adapterType: "process",
      adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      status: "paused", pauseReason: holds[0], pausedAt: new Date(), lifecycleHolds: holds });
    await db.update(issues).set({ status: "in_review",
      executionPolicy: { mode: "normal", commentRequired: true, stages: [{ id: stageId, type: "review", approvalsNeeded: 1,
        participants: [{ id: randomUUID(), type: "agent", agentId: reviewerId, userId: null }] }] },
      executionState: { status: "pending", currentStageId: stageId, currentStageIndex: 0, currentStageType: "review",
        currentParticipant: { type: "agent", agentId: reviewerId, userId: null }, returnAssignee: { type: "agent", agentId: f.agentId, userId: null },
        reviewRequest: null, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null } }).where(eq(issues.id, f.issueId));
    if (ranBefore) await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: reviewerId, issueId: f.issueId, status: "succeeded",
      startedAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000),
      responsibleUserId: f.userId, contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_assigned" } });
    if (gate === "budget") await spendTheBudget({ ...f, agentId: reviewerId });
    const action = await sweep(f);
    expect(action).toMatchObject({ ownerType: "board", cause: "execution_review_participant_recovery" });
    expect(readStopGate(action.evidence)).toBe(gate);
  });

  it("takes no word on money from an agent of another company", async () => {
    const f = await assignedTask(), other = await assignedTask();
    await db.update(agents).set({ status: "paused", pauseReason: "budget", pausedAt: new Date(), lifecycleHolds: ["budget"] })
      .where(eq(agents.id, other.agentId));
    await db.update(issues).set({ assigneeAgentId: other.agentId }).where(eq(issues.id, f.issueId));
    expect(readStopGate((await sweep(f)).evidence)).toBe("agent_not_invokable");
  });

  it.each([{ saved: "no gate", stopGate: undefined }, { saved: "a gate of a later release", stopGate: "something" }])(
    "reads no gate from a saved record with $saved", async ({ stopGate }) => {
      const f = await assignedTask("paused");
      const action = await sweep(f);
      const { stopGate: _written, ...older } = action.evidence;
      await db.update(issueRecoveryActions).set({ evidence: { ...older, ...(stopGate ? { stopGate } : {}) } }).where(eq(issueRecoveryActions.id, action.id));
      const [saved] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id));
      expect(readStopGate(saved!.evidence)).toBeNull();
    });
});
