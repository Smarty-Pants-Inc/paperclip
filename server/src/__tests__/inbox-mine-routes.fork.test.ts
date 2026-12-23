// Fork-only guards (Smarty-Pants-Inc/paperclip). Re-homed from the fork's
// inbox-mine-routes.test.ts when the upstream merge took upstream's file byte
// for byte. Keep upstream's test file untouched.
//
// Guards: d5107f55 "fix(issues): attention redactor builds both objects from an
// allow-list" (nested blocker attention on board and agent Mine reads).
// Frame (embedded Postgres harness, seed, appFor, addAgent, addTask) is
// upstream's file's, unchanged.
import { randomUUID } from "node:crypto";
import express from "express";
import { eq } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, heartbeatRuns, issueAccessGrants, issueRelations, issues, principalPermissionGrants } from "@paperclipai/db";
import { type CompactIssue } from "@paperclipai/shared";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("Mine inbox snapshot routes (fork guards)", () => {
  const ctx = useEmbeddedPostgres("inbox-mine-routes-");

  async function seed(name: string) {
    const fixture = await seedCompanyWithBoardAccess(ctx.db, name);
    await ctx.db.insert(authUsers).values({
      id: fixture.userId, name, email: `${fixture.userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    return fixture;
  }

  function appFor(userId: string | null, options: Parameters<typeof issueRoutes>[2] = {}, actor?: Express.Request["actor"]) {
    const app = express();
    app.use(express.json());
    if (actor) app.use((req, _res, next) => { req.actor = actor; next(); });
    else app.use(actorMiddleware(ctx.db, {
      deploymentMode: "authenticated",
      resolveSession: async () => userId ? {
        session: { id: `session-${userId}`, userId },
        user: { id: userId, name: "Inbox viewer", email: `${userId}@example.test` },
      } : null,
    }));
    app.use("/api", issueRoutes(ctx.db, {} as never, options));
    app.use("/api", agentRoutes(ctx.db));
    app.use(errorHandler);
    return app;
  }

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
    const f = await seed("Nested inbox attention"), agent = await addAgent(f.companyId);
    const hiddenId = randomUUID(), owner = `hidden-owner-${randomUUID()}`;
    const root = await addTask(f.companyId, f.userId, { title: "Readable blocked root", status: "blocked", assigneeAgentId: agent.id });
    const bridge = await addTask(f.companyId, owner, { title: "Readable bridge", status: "blocked" });
    const hidden = await addTask(f.companyId, owner, { id: hiddenId, identifier: `HIDDEN-${randomUUID()}`, title: "HIDDEN_NESTED_LEAF", visibility: "private", privacyRootIssueId: hiddenId, responsibleUserId: owner, status: "backlog" });
    await ctx.db.insert(issueRelations).values([
      { companyId: f.companyId, issueId: bridge.id, relatedIssueId: root.id, type: "blocks" },
      { companyId: f.companyId, issueId: hidden.id, relatedIssueId: bridge.id, type: "blocks" },
    ]);
    return { ...f, agent, root, hidden };
  }

  it("serves the Mine snapshot of a company with a long prefix", async () => {
    const f = await seed("Long prefix inbox"), prefix = `INBOX${"A".repeat(40)}`;
    await ctx.db.update(companies).set({ issuePrefix: prefix }).where(eq(companies.id, f.companyId));
    const answer = await request(appFor(f.userId)).get(`/api/companies/by-prefix/${prefix}/inbox/mine`).expect(200);
    expect(answer.body.companyId).toBe(f.companyId);
  });

  it("redacts hidden nested attention in board Mine failed-run context and retains readable leaves", async () => {
    const f = await nestedAttentionFixture();
    await ctx.db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agent.id, issueId: f.root.id, status: "failed", contextSnapshot: { issueId: f.root.id } });
    for (const readable of [false, true]) {
      if (readable) await ctx.db.insert(issueAccessGrants).values({ issueId: f.hidden.id, subjectType: "user", subjectId: f.userId, source: "explicit" });
      const res = await request(appFor(f.userId)).get(`/api/companies/${f.companyId}/inbox/mine`).expect(200);
      const row = res.body.contextIssues.find((issue: CompactIssue) => issue.id === f.root.id);
      expect(row.listProjection).toBe("rows");
      expect(row.blockerAttention.state).toBe("needs_attention");
      const json = JSON.stringify(res.body);
      for (const secret of [f.hidden.id, f.hidden.identifier!, f.hidden.title]) {
        if (readable) expect(json).toContain(secret); else expect(json).not.toContain(secret);
      }
    }
  });

  it("redacts agent Mine attention using the agent, never the selected inbox user's private access", async () => {
    const f = await nestedAttentionFixture();
    await ctx.db.insert(issueAccessGrants).values({ issueId: f.hidden.id, subjectType: "user", subjectId: f.userId, source: "explicit" });
    const actor = { type: "agent" as const, agentId: f.agent.id, companyId: f.companyId, source: "agent_key" as const };
    // Another person's Mine view needs the inbox:read grant (and the agent a company membership), as on the grant route.
    await ctx.db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "agent", principalId: f.agent.id, status: "active", membershipRole: "member", updatedAt: new Date() });
    await ctx.db.insert(principalPermissionGrants).values({ companyId: f.companyId, principalType: "agent", principalId: f.agent.id, permissionKey: "inbox:read", scope: null });
    for (const readable of [false, true]) {
      if (readable) await ctx.db.insert(issueAccessGrants).values({ issueId: f.hidden.id, subjectType: "agent", subjectId: f.agent.id, source: "explicit" });
      const res = await request(appFor(null, {}, actor)).get("/api/agents/me/inbox/mine").query({ userId: f.userId }).expect(200);
      expect(res.body.map((row: CompactIssue) => row.id)).toContain(f.root.id);
      expect(res.body[0].blockerAttention.state).toBe("needs_attention");
      const json = JSON.stringify(res.body);
      for (const secret of [f.hidden.id, f.hidden.identifier!, f.hidden.title]) {
        if (readable) expect(json).toContain(secret); else expect(json).not.toContain(secret);
      }
    }
  });
});
