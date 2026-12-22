import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companies, companyMemberships } from "@paperclipai/db";
import type { ClientScopes } from "@paperclipai/shared";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../auth/better-auth.js";
import type { Config } from "../config.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { createAgentLifecycle } from "../services/agent-lifecycle.js";
import { agentService } from "../services/agents.js";
import { boardAuthService } from "../services/board-auth.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

/** Who may read a company's primary agents and principals' agents. Real sign-in, keys, routes and database. */
describeEmbeddedPostgres("primary-agents and principal-agents access", () => {
  const ctx = useEmbeddedPostgres("primary-agents-access-");
  const app = express();
  const origin = "http://127.0.0.1:3100";
  const session = request.agent(app).set("Origin", origin);
  const companyId = randomUUID();
  const otherUserId = randomUUID();
  const originalSecret = process.env.BETTER_AUTH_SECRET;
  let userId: string;
  let ownAgentId: string;
  /** What each route answers a caller it admits: the other member's row. */
  const rows = new Map<string, unknown>();

  beforeAll(async () => {
    process.env.BETTER_AUTH_SECRET = randomUUID();
    const auth = createBetterAuthInstance(ctx.db, {
      deploymentMode: "authenticated", deploymentExposure: "private", authBaseUrlMode: "explicit",
      authPublicBaseUrl: origin, authDisableSignUp: false, allowedHostnames: ["127.0.0.1"], port: 3100,
    } as Config, [origin]);
    app.all("/api/auth/{*authPath}", createBetterAuthHandler(auth));
    app.use(express.json());
    app.use(actorMiddleware(ctx.db, {
      deploymentMode: "authenticated", resolveSession: (req) => resolveBetterAuthSession(auth, req),
    }));
    app.use("/api", primaryAgentRoutes(ctx.db));
    app.use(errorHandler);

    const member = await session.post("/api/auth/sign-up/email").send({
      name: "Member", email: "member@example.test", password: randomUUID(),
    }).expect(200);
    userId = member.body.user.id;
    const now = new Date();
    await ctx.db.insert(authUsers).values({
      id: otherUserId, name: "Other Member", email: "other@example.test", createdAt: now, updatedAt: now,
    });
    await ctx.db.insert(companies).values({ id: companyId, name: "Primaries", issuePrefix: "PRI" });
    await ctx.db.insert(companyMemberships).values([userId, otherUserId].map((principalId) => ({
      companyId, principalType: "user", principalId, membershipRole: "admin", status: "active",
    })));
    const hire = (name: string, createdByUserId: string) => createAgentLifecycle(ctx.db).requestHire(companyId, {
      name, adapterType: "process", status: "idle",
    }, { createdByUserId });
    ownAgentId = (await hire("Own-main", userId)).id;
    const otherAgentId = (await hire("Other-main", otherUserId)).id;
    await instanceSettingsService(ctx.db).updateExperimental({ principalAgentIds: [otherAgentId] });
    rows.set("primary-agents", [{ userId: otherUserId, userName: "Other Member", agentId: otherAgentId, conversationIssueId: null }]);
    rows.set("principal-agents", { agentIds: [otherAgentId] });
  });

  afterAll(() => {
    if (originalSecret === undefined) delete process.env.BETTER_AUTH_SECRET;
    else process.env.BETTER_AUTH_SECRET = originalSecret;
  });

  type BoardKeyOptions = { lockedProfile?: string; scopes?: ClientScopes };

  it.each(["primary-agents", "principal-agents"])("%s: lists to a signed-in member", async (route) => {
    await session.get(`/api/companies/${companyId}/${route}`).expect(200, rows.get(route) as object);
  });

  describe.each(["primary-agents", "principal-agents"])("%s with a key", (route) => {
    const path = `/api/companies/${companyId}/${route}`;
    async function readWithBoardKey(options: BoardKeyOptions) {
      const key = await boardAuthService(ctx.db).createNamedBoardApiKey({
        name: "Directory reader", userId, companyId, ...options,
      });
      const { status, body } = await request(app).get(path).auth(key.token, { type: "bearer" });
      return { status, body };
    }

    it.each<[string, BoardKeyOptions]>([
      ["full", {}],
      ["unlocked wildcard", { scopes: { actions: ["*"] } }],
    ])("lists to a %s board key", async (_kind, options) => {
      expect(await readWithBoardKey(options)).toEqual({ status: 200, body: rows.get(route) });
    });

    it.each<[string, BoardKeyOptions]>([
      ["profile-locked without scopes", { lockedProfile: "scanner" }],
      ["profile-locked with wildcard", { lockedProfile: "scanner", scopes: { actions: ["*"] } }],
      ["channel-scoped", { scopes: { channels: ["eng"], actions: ["*"] } }],
      ["action-scoped", { scopes: { actions: ["issue.read"] } }],
    ])("refuses a %s board key", async (_kind, options) => {
      expect(await readWithBoardKey(options)).toMatchObject({ status: 403, body: { code: "scope_denied" } });
    });

    it("refuses an agent key", async () => {
      const key = await agentService(ctx.db).createApiKey(ownAgentId, "Agent", { kind: "standard" }, { responsibleUserId: userId });
      const response = await request(app).get(path).auth(key.token, { type: "bearer" }).expect(403);
      expect(response.body.code).toBe("board_access_required");
    });
  });
});
