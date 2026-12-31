import { randomUUID } from "node:crypto";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { heartbeatService } from "../services/heartbeat.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

describe.skipIf(!recoveryPostgresSupport.supported)("Antigravity model refusal through heartbeat release", () => {
  let postgres: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let isolated: ReturnType<typeof createIsolatedTestHome>;

  beforeAll(async () => {
    postgres = await startRecoveryPostgres("antigravity-refusal-");
    db = createDb(postgres.connectionString);
    isolated = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", isolated.home);
    heartbeat = heartbeatService(db);
  }, 60_000);

  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await db?.$client.end({ timeout: 0 });
    await postgres?.cleanup();
    vi.unstubAllEnvs();
    isolated?.cleanup();
  });

  it.each([
    { source: "task", chat: false },
    { source: "agent", chat: false },
    { source: "task", chat: true },
  ])("stops once and leaves a visible refusal for $source model (chat=$chat)", async ({ source, chat }) => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID();
    const refused = "claude-opus-5-5";
    await db.insert(authUsers).values({ id: userId, name: "Test user", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Model selection", issuePrefix: `M${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Test agent", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {
        provider: "acpx", acpxAgent: "antigravity", acpxPermissionMode: "approve-reads",
        model: source === "agent" ? refused : "gemini-4-carbon-high",
      } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check model", issueNumber: 1,
      status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId,
      ...(chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" } : {}),
      assigneeAdapterOverrides: source === "task" ? { adapterConfig: { model: refused } } : null });

    const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    const comments = () => db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    expect.soft(finished).toMatchObject({ status: "failed", errorCode: "paperclip_runner_antigravity_model_not_gemini",
      error: expect.stringContaining("only accepts Gemini models"), nativeSessionId: null, scheduledRetryAt: null });
    expect.soft(finished.error).toContain(refused);
    expect.soft(await comments()).toMatchObject([{ authorType: "system", createdByRunId: run!.id, body: finished.error }]);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect.soft(agent.status).toBe("idle");
    expect.soft(issue).toMatchObject({ executionRunId: null, checkoutRunId: null,
      ...(chat ? { status: "in_review", conversationState: "waiting" } : {}) });
    expect.soft(await comments()).toHaveLength(1);
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)))
      .toEqual([{ id: run!.id }]);
  });
});
