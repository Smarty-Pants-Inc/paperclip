import { randomUUID } from "node:crypto";
import { authenticatedHttp, boardHttp, issueApi } from "./helpers/authenticated-routes.fork.js";
import { expect, it } from "vitest";
import { agents, authUsers, companyMemberships, heartbeatRuns, issueAccessGrants, issueRelations, issues, principalPermissionGrants } from "@paperclipai/db";
import { type CompactIssue } from "@paperclipai/shared";
import { agentService } from "../services/agents.js";
import { agentRoutes } from "../routes/agents.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("Mine inbox snapshot routes (fork guards)", () => {
  const ctx = useEmbeddedPostgres("inbox-mine-routes-");

  async function addAgent(companyId: string) {
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name: `Inbox agent ${randomUUID()}`, adapterType: "process", status: "active",
    }).returning();
    return agent!;
  }

  async function addTask(companyId: string, userId: string, values: Partial<typeof issues.$inferInsert> = {}) {
    const [task] = await ctx.db.insert(issues).values({
      companyId, title: "Inbox task", status: "todo", createdByUserId: userId, ...values,
    }).returning();
    return task!;
  }

  async function nestedAttentionFixture() {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Nested inbox attention");
    const agent = await addAgent(f.companyId);
    const board = await boardHttp(ctx.db, f.userId, issueApi(ctx.db));
    const hiddenId = randomUUID(), owner = `hidden-owner-${randomUUID()}`;
    const root = await addTask(f.companyId, f.userId, { title: "Readable blocked root", status: "blocked", assigneeAgentId: agent.id });
    const bridge = await addTask(f.companyId, owner, { title: "Readable bridge", status: "blocked" });
    const hidden = await addTask(f.companyId, owner, { id: hiddenId, identifier: `HIDDEN-${randomUUID()}`, title: "HIDDEN_NESTED_LEAF", visibility: "private", privacyRootIssueId: hiddenId, responsibleUserId: owner, status: "backlog" });
    await ctx.db.insert(issueRelations).values([
      { companyId: f.companyId, issueId: bridge.id, relatedIssueId: root.id, type: "blocks" },
      { companyId: f.companyId, issueId: hidden.id, relatedIssueId: bridge.id, type: "blocks" },
    ]);
    return { ...f, agent, root, hidden, board };
  }

  it("redacts hidden nested attention in board Mine failed-run context and retains readable leaves", async () => {
    const f = await nestedAttentionFixture();
    await ctx.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agent.id, issueId: f.root.id, status: "failed", contextSnapshot: { issueId: f.root.id } });
    for (const readable of [false, true]) {
      if (readable) await ctx.db.insert(issueAccessGrants).values({ issueId: f.hidden.id, subjectType: "user", subjectId: f.userId, source: "explicit" });
      const res = await f.board.get(`/api/companies/${f.companyId}/inbox/mine`).query({ includeNextMove: true }).expect(200);
      const row = res.body.contextIssues.find((issue: CompactIssue) => issue.id === f.root.id);
      expect(row.listProjection).toBe("rows");
      expect(row.blockerAttention.state).toBe("needs_attention");
      expect(row.nextMove).toEqual({ kind: "dependency", title: readable ? f.hidden.title : null });
      const json = JSON.stringify(res.body);
      for (const secret of [f.hidden.id, f.hidden.identifier!, f.hidden.title]) {
        if (readable) expect(json).toContain(secret); else expect(json).not.toContain(secret);
      }
    }
  });

  it("redacts agent Mine attention using the agent, never the selected inbox user's private access", async () => {
    const f = await nestedAttentionFixture();
    await ctx.db.insert(issueAccessGrants).values({ issueId: f.hidden.id, subjectType: "user", subjectId: f.userId, source: "explicit" });
    // The responsible user and inbox owner both have private access. Only the agent's grant changes.
    const responsibleUserId = f.hidden.responsibleUserId!;
    await ctx.db.insert(authUsers).values({
      id: responsibleUserId, name: "Responsible member", email: `${responsibleUserId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await ctx.db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "user", principalId: responsibleUserId,
      status: "active", membershipRole: "member",
    });
    const { token } = await agentService(ctx.db).createApiKey(f.agent.id, "Inbox reader", { kind: "standard" }, { responsibleUserId });
    const http = authenticatedHttp(ctx.db, token, agentRoutes(ctx.db));
    // Another person's Mine view needs the inbox:read grant (and the agent a company membership), as on the grant route.
    await ctx.db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "agent", principalId: f.agent.id, status: "active", membershipRole: "member", updatedAt: new Date() });
    await ctx.db.insert(principalPermissionGrants).values([
      { companyId: f.companyId, principalType: "user", principalId: responsibleUserId, permissionKey: "inbox:read", scope: null },
      { companyId: f.companyId, principalType: "agent", principalId: f.agent.id, permissionKey: "inbox:read", scope: null },
    ]);
    for (const readable of [false, true]) {
      if (readable) await ctx.db.insert(issueAccessGrants).values({ issueId: f.hidden.id, subjectType: "agent", subjectId: f.agent.id, source: "explicit" });
      const res = await http.get("/api/agents/me/inbox/mine").query({ userId: f.userId }).expect(200);
      expect(res.body.map((row: CompactIssue) => row.id)).toContain(f.root.id);
      expect(res.body[0].blockerAttention.state).toBe("needs_attention");
      const json = JSON.stringify(res.body);
      for (const secret of [f.hidden.id, f.hidden.identifier!, f.hidden.title]) {
        if (readable) expect(json).toContain(secret); else expect(json).not.toContain(secret);
      }
    }
  });
});
