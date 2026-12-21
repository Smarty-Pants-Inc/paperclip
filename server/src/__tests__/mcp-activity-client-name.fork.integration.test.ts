// Fork-only suite: an act done through a public-MCP connection must keep the
// connecting OAuth client's registered name on the activity it writes. The
// executor's mcp.tool_called row names the client, and route activity written
// inside the same dispatched request carries the client name through request
// context. Non-MCP acts stay unchanged and names are capped at 80 characters.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { activityLog, authUsers, companies, companyMemberships, issues, mcpOauthGrants } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { boardMutationGuard } from "../middleware/board-mutation-guard.js";
import { activityRoutes } from "../routes/activity.js";
import { issueRoutes } from "../routes/issues.js";
import { createMcpApiDispatch, createPublicMcpExecutor } from "../services/public-mcp/capabilities.js";
import { createPublicMcpOAuth } from "../services/public-mcp/oauth.js";
import * as assignmentWakeups from "../services/issue-assignment-wakeup.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("public MCP activity names the connecting client (fork)", () => {
  const ctx = useEmbeddedPostgres("mcp-activity-client-name-");
  const config = { origin: "https://paperclip.example", resource: "https://paperclip.example/mcp/paperclip" };
  const redirectUri = "https://client.example/callback";
  const verifier = randomBytes(32).toString("base64url");
  const challenge = createHash("sha256").update(verifier).digest("base64url");

  async function seedCompany() {
    const userId = `user-${randomUUID()}`;
    const companyId = randomUUID();
    await ctx.db.insert(authUsers).values({
      id: userId, name: "Paul", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await ctx.db.insert(companies).values({
      id: companyId, name: "MCP activity company", issuePrefix: `M${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
    });
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner", updatedAt: new Date(),
    });
    return {
      companyId,
      userId,
      actor: {
        type: "board" as const,
        source: "session" as const,
        userId,
        companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "owner", status: "active" }],
        isInstanceAdmin: false,
      },
    };
  }

  async function grantFor(clientName: string) {
    const oauth = createPublicMcpOAuth(ctx.db, config);
    const client = await oauth.register({ client_name: clientName, redirect_uris: [redirectUri] }, randomUUID());
    return { oauth, client };
  }

  async function connect(oauth: ReturnType<typeof createPublicMcpOAuth>, clientId: string, companyId: string, actor: Express.Request["actor"]) {
    const url = await oauth.authorize({
      client_id: clientId, redirect_uri: redirectUri, resource: config.resource,
      scope: "paperclip:read paperclip:write offline_access", state: "state", response_type: "code",
      code_challenge: challenge, code_challenge_method: "S256",
    });
    const requestId = url.split("/").at(-1)!;
    const consent = await oauth.consent(requestId, actor, { decision: "approve", companyId, allowWrites: true });
    const code = new URL(consent.redirectUrl).searchParams.get("code")!;
    return oauth.token({
      grant_type: "authorization_code", client_id: clientId, redirect_uri: redirectUri, resource: config.resource,
      code, code_verifier: verifier,
    });
  }

  function appWith(api: express.Router, actor?: Express.Request["actor"]) {
    const app = express();
    app.use(express.json());
    if (actor) app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api", api);
    app.use(errorHandler);
    return app;
  }

  async function apiRouter() {
    const storageDir = await mkdtemp(join(tmpdir(), "mcp-activity-"));
    const api = express.Router();
    api.use(boardMutationGuard());
    api.use(issueRoutes(ctx.db, createStorageService(createLocalDiskStorageProvider(storageDir))));
    api.use(activityRoutes(ctx.db));
    return { api, cleanup: () => rm(storageDir, { recursive: true, force: true }) };
  }

  it("renders the actor's row with the registered client name on the tool and route rows, and leaves a non-MCP act unchanged", async () => {
    const f = await seedCompany();
    const { oauth, client } = await grantFor("Agent X on Server Y");
    const tokens = await connect(oauth, client.client_id, f.companyId, f.actor);
    const principal = await oauth.authenticate(tokens.access_token);
    const { api, cleanup } = await apiRouter();
    const wake = vi.spyOn(assignmentWakeups, "queueIssueAssignmentWakeup").mockResolvedValue(null);
    try {
      const execute = createPublicMcpExecutor(ctx.db, oauth, createMcpApiDispatch(api));
      const result = await execute(tokens.access_token, "paperclip_create_task", {
        companyId: f.companyId,
        requestId: randomUUID(),
        title: "Written through a public connection",
        description: "Recorded with the connecting client's registered name.",
      });
      const taskId = (result as { task: { id: string } }).task.id;

      const rows = await ctx.db.select().from(activityLog).where(eq(activityLog.companyId, f.companyId));
      const toolRow = rows.find((row) => row.action === "mcp.tool_called");
      expect(toolRow).toMatchObject({
        actorType: "user", actorId: f.userId, entityType: "mcp_connection", entityId: principal.grant.id,
        details: { clientId: client.client_id, operation: "paperclip_create_task", clientName: "Agent X on Server Y" },
      });
      const routeRow = rows.find((row) => row.action === "issue.created" && row.entityId === taskId);
      expect(routeRow, JSON.stringify(rows.map((row) => [row.action, row.entityId, row.details]))).toBeTruthy();
      expect(routeRow!.details).toMatchObject({ clientName: "Agent X on Server Y" });

      const readApp = appWith(activityRoutes(ctx.db), f.actor);
      const issueActivity = await request(readApp).get(`/api/issues/${taskId}/activity`).expect(200);
      const apiRouteRow = issueActivity.body.find((row: { id: string }) => row.id === routeRow!.id);
      expect(apiRouteRow.details).toMatchObject({ clientName: "Agent X on Server Y" });

      // A separate act by the same person without the MCP connection writes no client name.
      const manual = await request(appWith(api, f.actor)).post(`/api/companies/${f.companyId}/issues`)
        .set("origin", "http://localhost:3100")
        .send({
          title: "Written directly", description: "A non-MCP act stays unchanged.",
        }).expect(201);
      expect(manual.body.title).toBe("Written directly");
      const manualRow = (await ctx.db.select().from(activityLog).where(and(
        eq(activityLog.companyId, f.companyId), eq(activityLog.action, "issue.created"), eq(activityLog.entityId, manual.body.id),
      )))[0];
      expect(manualRow).toBeTruthy();
      expect(manualRow!.details ?? {}).not.toHaveProperty("clientName");
    } finally {
      wake.mockRestore();
      await cleanup();
    }
  });

  it("cuts the stored client name to 80 characters", async () => {
    const f = await seedCompany();
    const longName = `${"N".repeat(70)}-extra-tail-that-is-cut`;
    const { oauth, client } = await grantFor(longName);
    const tokens = await connect(oauth, client.client_id, f.companyId, f.actor);
    const { api, cleanup } = await apiRouter();
    const wake = vi.spyOn(assignmentWakeups, "queueIssueAssignmentWakeup").mockResolvedValue(null);
    try {
      const execute = createPublicMcpExecutor(ctx.db, oauth, createMcpApiDispatch(api));
      const result = await execute(tokens.access_token, "paperclip_create_task", {
        companyId: f.companyId,
        requestId: randomUUID(),
        title: "Long client name",
        description: "The displayed authority is bounded.",
      });
      const taskId = (result as { task: { id: string } }).task.id;
      const rows = await ctx.db.select().from(activityLog).where(and(
        eq(activityLog.companyId, f.companyId), eq(activityLog.action, "issue.created"), eq(activityLog.entityId, taskId),
      ));
      expect(rows).toHaveLength(1);
      expect((rows[0]!.details as { clientName?: string }).clientName).toBe(longName.slice(0, 80));
      const toolRow = (await ctx.db.select().from(activityLog).where(and(
        eq(activityLog.companyId, f.companyId), eq(activityLog.action, "mcp.tool_called"),
      )))[0];
      expect((toolRow!.details as { clientName?: string }).clientName).toBe(longName.slice(0, 80));
      expect((await ctx.db.select().from(mcpOauthGrants).where(eq(mcpOauthGrants.clientId, client.client_id)))).toHaveLength(1);
      const task = (await ctx.db.select().from(issues).where(eq(issues.id, taskId)))[0];
      expect(task?.title).toBe("Long client name");
    } finally {
      wake.mockRestore();
      await cleanup();
    }
  });
});
