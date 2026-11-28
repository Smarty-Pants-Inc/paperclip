import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import { requestConversationIntentRun } from "../services/conversation-intent-run.js";
import { heartbeatService } from "../services/heartbeat.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// Keep reason: speculative execution must not borrow another person's session,
// manufacture provider input, multiply runs, reset state, or extend its budget.
describeEmbeddedPostgres("conversation intent reservation", () => {
  const ctx = useEmbeddedPostgres("paperclip-conversation-intent-");
  beforeEach(() => vi.stubEnv("PAPERCLIP_SANDBOX_PREWARM", "true"));
  afterEach(() => { vi.unstubAllEnvs(); vi.restoreAllMocks(); });
  async function seed() {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Intent");
    const [agent] = await ctx.db.insert(agents).values({ companyId: f.companyId, name: randomUUID(), role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } }).returning();
    const [issue] = await ctx.db.insert(issues).values({ companyId: f.companyId, title: "Daily conversation", status: "in_review",
      assigneeAgentId: agent!.id, responsibleUserId: f.userId, conversationUserId: f.userId,
      conversationAgentId: agent!.id, conversationState: "waiting", conversationSessionGeneration: 3 }).returning();
    const sessionId = randomUUID();
    const [source] = await ctx.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: agent!.id, issueId: issue!.id,
      nativeIssueId: issue!.id, nativeSessionId: sessionId, runtimeMode: "native", status: "succeeded", finishedAt: new Date(),
      contextSnapshot: { issueId: issue!.id, conversationSessionGeneration: 3 },
      runnerProfileJson: { sessionCheckpoint: { identity: { sessionId }, providerSessionId: "saved-pi", activeTurnId: null } } }).returning();
    const [session] = await ctx.db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: agent!.id, adapterType: "paperclip_runner",
      taskKey: issue!.id, sessionParamsJson: { sessionId }, sessionDisplayId: "saved-pi", lastRunId: source!.id }).returning();
    const [environment] = await ctx.db.insert(environments).values({ name: randomUUID(), driver: "sandbox", config: {} }).returning();
    const [lease] = await ctx.db.insert(environmentLeases).values({ companyId: f.companyId, environmentId: environment!.id, issueId: issue!.id,
      heartbeatRunId: source!.id, leasePolicy: "reuse_by_environment", status: "released", provider: "fake", providerLeaseId: randomUUID(),
      metadata: { agentId: agent!.id, remoteExecutionTermination: { state: "stopped" } } }).returning();
    const heartbeat = heartbeatService(ctx.db);
    const input = { db: ctx.db, companyId: f.companyId, issueId: issue!.id, userId: f.userId, wakeup: heartbeat.wakeup };
    return { ...f, agent: agent!, issue: issue!, source: source!, session: session!, lease: lease!, input, heartbeat };
  }
  it("collapses concurrent tabs onto one durable reservation without changing user, session or deadline", async () => {
    const f = await seed();
    const before = await ctx.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.id, f.session.id));
    await Promise.all([requestConversationIntentRun(f.input), requestConversationIntentRun(f.input)]);
    const runs = await ctx.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")));
    expect(runs).toHaveLength(1);
    const run = runs[0]!;
    expect(run.responsibleUserId).toBe(f.userId);
    expect(run.agentId).toBe(f.issue.conversationAgentId);
    expect(run.contextSnapshot).toMatchObject({ wakeReason: "conversation_intent", conversationSessionGeneration: 3,
      conversationIntent: { state: "waiting", intentId: expect.any(String) },
      conversationIntentBinding: { userId: f.userId, agentId: f.agent.id, normalizedSessionId: f.source.nativeSessionId } });
    const deadline = (run.contextSnapshot!.conversationIntent as { deadlineAt: string }).deadlineAt;
    await requestConversationIntentRun(f.input);
    expect((await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!.contextSnapshot!.conversationIntent)
      .toMatchObject({ deadlineAt: deadline });
    expect(await ctx.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.id, f.session.id))).toEqual(before);
  });
  it("never treats a public reason or JSON marker as private authority", async () => {
    const f = await seed();
    expect(await f.heartbeat.wakeup(f.agent.id, { reason: "conversation_intent", requestedByActorType: "user", requestedByActorId: f.userId,
      payload: { issueId: f.issue.id }, contextSnapshot: { conversationIntent: { state: "waiting" }, conversationIntentBinding: {} } })).toBeNull();
    expect(await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toEqual([f.source]);
  });
  it("does not borrow another person's conversation even when readable", async () => {
    const f = await seed();
    const wakeup = vi.fn();
    expect(await requestConversationIntentRun({ ...f.input, userId: "page-viewer", wakeup })).toMatchObject({ outcome: "skipped", reason: "conversation_not_owned" });
    expect(wakeup).not.toHaveBeenCalled();
  });
  it.each(["disabled", "reset", "paused", "missing-checkpoint", "wrong-provider", "not-stopped"])('fails closed for %s without altering saved state', async kind => {
    const f = await seed();
    if (kind === "disabled") vi.stubEnv("PAPERCLIP_SANDBOX_PREWARM", "false");
    if (kind === "reset") await ctx.db.update(issues).set({ conversationSessionGeneration: 4 }).where(eq(issues.id, f.issue.id));
    if (kind === "paused") await ctx.db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agent.id));
    if (kind === "wrong-provider") await ctx.db.update(agents).set({ adapterConfig: { provider: "codex" } }).where(eq(agents.id, f.agent.id));
    if (kind === "missing-checkpoint") await ctx.db.update(heartbeatRuns).set({ runnerProfileJson: {} }).where(eq(heartbeatRuns.id, f.source.id));
    if (kind === "not-stopped") await ctx.db.update(environmentLeases).set({ metadata: { agentId: f.agent.id } }).where(eq(environmentLeases.id, f.lease.id));
    const wakeup = vi.fn();
    expect(await requestConversationIntentRun({ ...f.input, wakeup })).toMatchObject({ outcome: "skipped" });
    expect(wakeup).not.toHaveBeenCalled();
    expect(await ctx.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.id, f.session.id))).toEqual([f.session]);
  });
});
