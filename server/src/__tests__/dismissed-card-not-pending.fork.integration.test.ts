// test-budget:allow-standalone-db: fork-only real-Postgres RED that a human-dismissed card is not a live pending card for agent-facing readers; route, attention lane, agent prompt and projection readers all use embedded PostgreSQL.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents,
  companyMemberships,
  heartbeatRuns,
  issueThreadInteractions,
  issues,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { loadInteractionLane } from "../services/attention-source-lanes.js";
import { createAttentionReadTiming } from "../services/attention-read-timing.js";
import { getConversationConfirmationContext } from "../services/conversation-confirmation-context.js";
import { executionProjectionForRun } from "../services/execution-projection.js";
import { readAddressedInteractionWake } from "../services/heartbeat/run-preparation.js";
import { readTaskQuestionContext } from "../services/issue-question-context.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

// A person dismissing a card writes only dismissedAt / dismissedByUserId and keeps
// status = "pending" so another board person can still resolve it. Product text says
// the dismissed request is deferred to history, so no agent-facing reader may count
// it as a live pending card.
describeEmbeddedPostgres("a dismissed card is not pending for agent readers", () => {
  const ctx = useEmbeddedPostgres("paperclip-dismissed-card-not-pending-");

  async function task(label: string) {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, label);
    const agentId = randomUUID();
    await ctx.db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Worker",
      role: "engineer",
      status: "idle",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      permissions: {},
    });
    const issueId = randomUUID();
    await ctx.db.insert(issues).values({
      id: issueId,
      companyId,
      title: label,
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: agentId,
    });
    return {
      companyId,
      userId,
      actor,
      agentId,
      issueId,
      board: routeApp(ctx.db, actor, issueRoutes),
    };
  }

  async function insertCard(
    f: Awaited<ReturnType<typeof task>>,
    values: Partial<typeof issueThreadInteractions.$inferInsert> & { kind: string; payload: unknown },
  ) {
    const [row] = await ctx.db
      .insert(issueThreadInteractions)
      .values({ companyId: f.companyId, issueId: f.issueId, createdByAgentId: f.agentId, status: "pending", ...values } as unknown as typeof issueThreadInteractions.$inferInsert)
      .returning();
    return row!;
  }

  async function dismiss(f: Awaited<ReturnType<typeof task>>, cardId: string) {
    const res = await request(f.board)
      .post(`/api/issues/${f.issueId}/interactions/${cardId}/dismiss`)
      .send({})
      .expect(200);
    expect(res.body).toMatchObject({
      id: cardId,
      status: "pending",
      dismissedByUserId: f.userId,
      resolvedAt: null,
      result: null,
    });
    expect(res.body.dismissedAt).toEqual(expect.any(String));
  }

  async function addBoardUser(companyId: string) {
    const userId = `user-${randomUUID()}`;
    await ctx.db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "owner",
      updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId,
      principalId: userId,
      membershipRole: "owner",
      grantedByUserId: null,
    });
    return {
      userId,
      actor: {
        type: "board" as const,
        source: "session",
        userId,
        companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "owner", status: "active" }],
        isInstanceAdmin: false,
      },
    };
  }

  async function addAgentRun(f: Awaited<ReturnType<typeof task>>) {
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: runId,
      companyId: f.companyId,
      agentId: f.agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: f.issueId,
      invocationSource: "on_demand",
      startedAt: new Date(),
      runtimeModeResolvedAt: new Date(),
      responsibleUserId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId },
    });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.issueId));
    return routeApp(
      ctx.db,
      { type: "agent", source: "agent_jwt", companyId: f.companyId, agentId: f.agentId, runId } as never,
      issueRoutes,
    );
  }

  const questionPayload = (prompt: string) => ({
    version: 1 as const,
    questions: [
      {
        id: "choice",
        prompt,
        selectionMode: "single" as const,
        required: true,
        allowOther: false,
        options: [{ id: "yes", label: "Yes" }],
      },
    ],
  });

  const confirmationPayload = (prompt: string) => ({ version: 1 as const, prompt });

  it("keeps the pending row for another board person, but the agent's card reader omits it", async () => {
    const f = await task("Agent card reader");
    const question = await insertCard(f, {
      kind: "ask_user_questions",
      continuationPolicy: "wake_assignee",
      title: "Which colour?",
      payload: questionPayload("Which colour?"),
    });
    const confirmation = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      title: "Proceed?",
      payload: confirmationPayload("Proceed?"),
    });
    await dismiss(f, question.id);
    await dismiss(f, confirmation.id);

    // The stored row keeps status pending, so another board person can still see and resolve it.
    const other = await addBoardUser(f.companyId);
    const otherView = await request(routeApp(ctx.db, other.actor, issueRoutes))
      .get(`/api/issues/${f.issueId}/interactions`)
      .expect(200);
    expect(otherView.body).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ id: question.id, status: "pending", dismissedByUserId: f.userId }),
        expect.objectContaining({ id: confirmation.id, status: "pending", dismissedByUserId: f.userId }),
      ]),
    );

    // The assignee agent's card reader never counts a dismissed card as pending.
    const agentApp = await addAgentRun(f);
    const agentView = await request(agentApp)
      .get(`/api/issues/${f.issueId}/interactions`)
      .expect(200);
    expect(agentView.body.filter((row: { id: string }) => row.id === question.id || row.id === confirmation.id)).toEqual([]);
  }, 60_000);

  it("does not count a dismissed request confirmation in the attention lane feed or pending facts", async () => {
    const f = await task("Attention lane");
    const live = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      title: "Still live?",
      payload: confirmationPayload("Still live?"),
    });
    const dismissed = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      title: "Already deferred?",
      payload: confirmationPayload("Already deferred?"),
    });
    await dismiss(f, dismissed.id);

    const lane = await loadInteractionLane({
      readDb: ctx.db,
      companyId: f.companyId,
      summaryOnly: false,
      includeQueues: true,
      dismissals: new Map(),
      timing: createAttentionReadTiming(),
    });
    expect(lane.feedInteractionRows.map((row) => row.id)).toEqual([live.id]);
    expect(lane.pendingInteractionFacts.map((row) => row.id)).toEqual([live.id]);
  }, 60_000);

  it("leaves dismissed confirmations out of the agent's conversation confirmation context", async () => {
    const f = await task("Conversation confirmation context");
    await ctx.db.update(issues).set({
      conversationAgentId: f.agentId,
      conversationUserId: f.userId,
      conversationState: "active",
      assigneeAgentId: f.agentId,
    }).where(eq(issues.id, f.issueId));
    const live = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      title: "Live confirmation",
      payload: confirmationPayload("Live confirmation"),
    });
    const dismissed = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      title: "Dismissed confirmation",
      payload: confirmationPayload("Dismissed confirmation"),
    });
    await dismiss(f, dismissed.id);

    const context = await getConversationConfirmationContext({
      db: ctx.db,
      companyId: f.companyId,
      issueId: f.issueId,
      agentId: f.agentId,
    });
    expect(context?.cards.map((card) => card.id)).toEqual([live.id]);
  }, 60_000);

  it("does not wake an addressed agent for a dismissed card", async () => {
    const f = await task("Addressed interaction wake");
    const ownerAgentId = randomUUID();
    const targetAgentId = randomUUID();
    await ctx.db.insert(agents).values([
      { id: ownerAgentId, companyId: f.companyId, name: "Owner", role: "engineer", status: "idle", adapterType: "process" },
      { id: targetAgentId, companyId: f.companyId, name: "Addressee", role: "engineer", status: "idle", adapterType: "process" },
    ]);
    await ctx.db.update(issues).set({ assigneeAgentId: ownerAgentId }).where(eq(issues.id, f.issueId));
    const live = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      addresseeAgentId: targetAgentId,
      createdByAgentId: ownerAgentId,
      title: "Answer this",
      payload: confirmationPayload("Answer this"),
    });
    const dismissed = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      addresseeAgentId: targetAgentId,
      createdByAgentId: ownerAgentId,
      title: "Already dismissed",
      payload: confirmationPayload("Already dismissed"),
    });
    await dismiss(f, dismissed.id);

    const readWake = (cardId: string) => readAddressedInteractionWake({
      db: ctx.db,
      companyId: f.companyId,
      agentId: targetAgentId,
      issueId: f.issueId,
      contextSnapshot: { wakeReason: "interaction_pending", interactionId: cardId },
    });
    expect(await readWake(live.id)).toMatchObject({ id: live.id, kind: "request_confirmation" });
    expect(await readWake(dismissed.id)).toBeNull();
  }, 60_000);

  it("marks a dismissed protected request historical in the agent's task question context while keeping its gate", async () => {
    const f = await task("Task question context");
    await ctx.db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    const protectedRequest = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      title: "Approve deployment?",
      effectiveResolverPolicySource: "company_cap",
      payload: confirmationPayload("Approve deployment?"),
    });
    await dismiss(f, protectedRequest.id);

    const context = await readTaskQuestionContext(ctx.db, {
      companyId: f.companyId,
      issueId: f.issueId,
    });
    expect(context.questions.find((question) => question.id === protectedRequest.id)?.historical).toBe(true);
  }, 60_000);

  it("does not show a succeeded run waiting for an answer on a dismissed card", async () => {
    const f = await task("Execution projection");
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: runId,
      companyId: f.companyId,
      agentId: f.agentId,
      issueId: f.issueId,
      nativeIssueId: f.issueId,
      status: "succeeded",
      runtimeMode: "native",
      invocationSource: "on_demand",
      startedAt: new Date(Date.now() - 60_000),
      finishedAt: new Date(Date.now() - 30_000),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId },
    });
    const dismissed = await insertCard(f, {
      kind: "request_confirmation",
      continuationPolicy: "none",
      title: "Already dismissed",
      payload: confirmationPayload("Already dismissed"),
    });
    await dismiss(f, dismissed.id);

    const projection = await executionProjectionForRun(ctx.db, f.companyId, runId);
    expect(projection?.phase).toBe("completed");
  }, 60_000);
});
