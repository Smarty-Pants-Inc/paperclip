import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, budgetPolicies, companies, companyMemberships, costEvents, createDb, authUsers, issueRecoveryActions,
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

  it("reads no gate from a record without one, or with an unknown one", () => {
    expect(readStopGate(null)).toBeNull();
    expect(readStopGate({ routingPolicy: "board_escalation_no_takeover_v1" })).toBeNull();
    expect(readStopGate({ stopGate: null })).toBeNull();
    expect(readStopGate({ stopGate: "something" })).toBeNull();
  });
});
