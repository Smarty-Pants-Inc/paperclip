import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents,
  authUsers,
  companies,
  companyMemberships,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

const questionsPayload = {
  version: 1 as const,
  questions: [
    {
      id: "direction",
      prompt: "Which direction should this take?",
      selectionMode: "single" as const,
      required: true,
      options: [
        { id: "left", label: "Left" },
        { id: "right", label: "Right" },
      ],
    },
  ],
};

describeEmbeddedPostgres("asking agent sees who an interaction card reached", () => {
  const ctx = useEmbeddedPostgres("paperclip-interaction-create-audience-", {
    resetEach: async (db) => {
      await db.execute(sql`TRUNCATE TABLE companies CASCADE`);
      await db.delete(authUsers);
    },
  });

  async function task() {
    const {
      companyId,
      userId: decisionOwnerId,
      actor: board,
    } = await seedCompanyWithBoardAccess(ctx.db, "Interaction audience");
    const addresseeUserId = randomUUID();
    await ctx.db.insert(authUsers).values([
      {
        id: decisionOwnerId,
        name: "Decision Owner",
        email: `${decisionOwnerId}@example.test`,
        createdAt: new Date(),
        updatedAt: new Date(),
      },
      {
        id: addresseeUserId,
        name: "Addressee",
        email: `${addresseeUserId}@example.test`,
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    ]);
    await ctx.db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: addresseeUserId,
      status: "active",
      membershipRole: "owner",
      updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId,
      principalId: addresseeUserId,
      membershipRole: "owner",
      grantedByUserId: null,
    });
    await ctx.db
      .update(companies)
      .set({ defaultDecisionOwnerUserId: decisionOwnerId })
      .where(eq(companies.id, companyId));

    const [agent] = await ctx.db
      .insert(agents)
      .values({
        companyId,
        name: "Worker",
        role: "engineer",
        status: "running",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" },
      })
      .returning();
    const issueId = randomUUID();
    const runId = randomUUID();
    await ctx.db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Task",
      status: "in_progress",
      assigneeAgentId: agent!.id,
      createdByAgentId: agent!.id,
    });
    await ctx.db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId: agent!.id,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: issueId,
      invocationSource: "on_demand",
      startedAt: new Date(),
      runtimeModeResolvedAt: new Date(),
      responsibleUserId: decisionOwnerId,
      contextSnapshot: { issueId, taskId: issueId },
    });
    await ctx.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

    const agentActor = {
      type: "agent",
      source: "agent_jwt",
      agentId: agent!.id,
      companyId,
      runId,
    };
    return {
      companyId,
      decisionOwnerId,
      addresseeUserId,
      agentId: agent!.id,
      issueId,
      runId,
      app: routeApp(ctx.db, agentActor as never, issueRoutes),
      board,
    };
  }

  it("resolves an unaddressed agent card to the company's default decision owner", async () => {
    const f = await task();
    const response = await request(f.app)
      .post(`/api/issues/${f.issueId}/interactions`)
      .send({
        kind: "ask_user_questions",
        title: "Which direction?",
        payload: questionsPayload,
      });
    expect(response.status, response.text).toBe(201);
    expect(response.body.audience).toEqual({
      kind: "user",
      userId: f.decisionOwnerId,
      reason: "escalation_owner",
    });
  }, 60_000);

  it("keeps the explicit addressee as the card's audience", async () => {
    const f = await task();
    const response = await request(f.app)
      .post(`/api/issues/${f.issueId}/interactions`)
      .send({
        kind: "ask_user_questions",
        title: "Which direction?",
        addresseeUserId: f.addresseeUserId,
        payload: questionsPayload,
      });
    expect(response.status, response.text).toBe(201);
    expect(response.body.audience).toEqual({
      kind: "user",
      userId: f.addresseeUserId,
      reason: "addressee",
    });
  }, 60_000);

  it("does not show a private task's assignee or instigator to a company member who cannot read it", async () => {
    const f = await task();
    const nonReaderUserId = randomUUID();
    await ctx.db.insert(authUsers).values({
      id: nonReaderUserId,
      name: "Company Member",
      email: `${nonReaderUserId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await ctx.db.insert(companyMemberships).values({
      companyId: f.companyId,
      principalType: "user",
      principalId: nonReaderUserId,
      status: "active",
      membershipRole: "operator",
      updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId: f.companyId,
      principalId: nonReaderUserId,
      membershipRole: "operator",
      grantedByUserId: null,
    });
    // The task is private to its responsible user. Its assignee and instigator
    // are people whose identities the create response's audience carries.
    await ctx.db
      .update(issues)
      .set({
        visibility: "private",
        privacyRootIssueId: f.issueId,
        responsibleUserId: f.decisionOwnerId,
        createdByUserId: f.decisionOwnerId,
        assigneeAgentId: null,
        assigneeUserId: f.addresseeUserId,
      })
      .where(eq(issues.id, f.issueId));

    const nonReaderApp = routeApp(
      ctx.db,
      {
        ...f.board,
        userId: nonReaderUserId,
        memberships: [{ companyId: f.companyId, membershipRole: "operator", status: "active" }],
      } as never,
      issueRoutes,
    );
    const response = await request(nonReaderApp)
      .post(`/api/issues/${f.issueId}/interactions`)
      .send({
        kind: "ask_user_questions",
        title: "Which direction?",
        payload: questionsPayload,
      });
    expect(response.status, response.text).toBe(404);
    expect(response.body).toEqual({ error: "Issue not found" });
    expect(response.text).not.toContain(f.addresseeUserId);
    expect(response.text).not.toContain(f.decisionOwnerId);
  }, 60_000);
});
