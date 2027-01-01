import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, companyMemberships } from "@paperclipai/db";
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

describeEmbeddedPostgres("GET /companies/:companyId/principal-agents", () => {
  const ctx = useEmbeddedPostgres("principal-agents-");
  const app = express();
  const origin = "http://127.0.0.1:3100";
  const session = request.agent(app).set("Origin", origin);
  const companyId = randomUUID();
  const path = `/api/companies/${companyId}/principal-agents`;
  const originalSecret = process.env.BETTER_AUTH_SECRET;
  let userId: string;
  let agentId: string;

  beforeAll(async () => {
    process.env.BETTER_AUTH_SECRET = randomUUID();
    const auth = createBetterAuthInstance(ctx.db, {
      deploymentMode: "authenticated", deploymentExposure: "private", authBaseUrlMode: "explicit",
      authPublicBaseUrl: origin, authDisableSignUp: false, allowedHostnames: ["127.0.0.1"], port: 3100,
    } as Config, [origin]);
    app.all("/api/auth/{*authPath}", createBetterAuthHandler(auth));
    app.use(actorMiddleware(ctx.db, {
      deploymentMode: "authenticated", resolveSession: (req) => resolveBetterAuthSession(auth, req),
    }));
    app.use("/api", primaryAgentRoutes(ctx.db));
    app.use(errorHandler);

    const member = await session.post("/api/auth/sign-up/email").send({
      name: "Member", email: "member@example.test", password: randomUUID(),
    }).expect(200);
    userId = member.body.user.id;
    await ctx.db.insert(companies).values({ id: companyId, name: "Directory", issuePrefix: "DIR" });
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, membershipRole: "admin", status: "active",
    });
    const agent = await createAgentLifecycle(ctx.db).requestHire(companyId, {
      name: "Main", adapterType: "process", status: "idle",
    }, { createdByUserId: userId });
    agentId = agent.id;
  });

  afterAll(() => {
    if (originalSecret === undefined) delete process.env.BETTER_AUTH_SECRET;
    else process.env.BETTER_AUTH_SECRET = originalSecret;
  });

  type BoardKeyOptions = { lockedProfile?: string; scopes?: ClientScopes };
  async function readWithBoardKey(options: BoardKeyOptions) {
    const key = await boardAuthService(ctx.db).createNamedBoardApiKey({
      name: "Directory reader", userId, companyId, ...options,
    });
    return request(app).get(path).auth(key.token, { type: "bearer" });
  }

  describe.each(["set", "unset"])("mark %s", (mark) => {
    const agentIds = () => mark === "set" ? [agentId] : null;
    beforeAll(async () => {
      await instanceSettingsService(ctx.db).updateExperimental({ principalAgentIds: agentIds() });
    });

    it("allows a signed-in member", async () => {
      await session.get(path).expect(200, { agentIds: agentIds() });
    });

    it.each<[string, BoardKeyOptions]>([
      ["full", {}],
      ["unlocked wildcard", { scopes: { actions: ["*"] } }],
    ])("allows %s board key", async (_kind, options) => {
      const response = await readWithBoardKey(options);
      expect(response.status).toBe(200);
      expect(response.body).toEqual({ agentIds: agentIds() });
    });

    it.each<[string, BoardKeyOptions]>([
      ["profile-locked without scopes", { lockedProfile: "scanner" }],
      ["profile-locked with wildcard", { lockedProfile: "scanner", scopes: { actions: ["*"] } }],
      ["channel-scoped", { scopes: { channels: ["eng"], actions: ["*"] } }],
      ["action-scoped", { scopes: { actions: ["issue.read"] } }],
    ])("refuses %s board key", async (_kind, options) => {
      const response = await readWithBoardKey(options);
      expect(response.status).toBe(403);
      expect(response.body.code).toBe("scope_denied");
    });

    it("refuses an agent key", async () => {
      const key = await agentService(ctx.db).createApiKey(agentId, "Agent", { kind: "standard" }, { responsibleUserId: userId });
      const response = await request(app).get(path).auth(key.token, { type: "bearer" }).expect(403);
      expect(response.body.code).toBe("board_access_required");
    });
  });
});
