// test-budget:allow-standalone-db: fork-only real-Postgres case for instance administrator rights on a managed instance through the public MCP personal grant path.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import express, { type Request } from "express";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  instanceSettings,
  instanceUserRoles,
  mcpOauthTokens,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createPublicMcpOAuth, DEVICE_GRANT, hashMcpSecret } from "../services/public-mcp/oauth.js";
import { createMcpApiDispatch, createPublicMcpExecutor } from "../services/public-mcp/capabilities.js";
import { instanceServerMetricsRoutes } from "../routes/instance-server-metrics.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { invalidateInstanceSettingsCache } from "../services/instance-settings-cache.js";
import { McpApiError } from "../services/public-mcp/contracts.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const config = { origin: "https://paperclip.example", resource: "https://paperclip.example/mcp/paperclip" };
const agentConfig = { origin: "https://paperclip.example", resource: "https://paperclip.example/mcp/runner" };
const redirectUri = "https://client.example/callback";
const configureScope = "paperclip:read paperclip:write paperclip:configure offline_access";

suite("public MCP personal grants and the operator-managed instance marker", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  let oauth!: ReturnType<typeof createPublicMcpOAuth>;
  const companyId = randomUUID();
  const otherCompanyId = randomUUID();
  const adminId = `admin-${randomUUID()}`;
  const memberId = `member-${randomUUID()}`;
  const viewerId = `viewer-${randomUUID()}`;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-public-mcp-operator-managed-");
    db = createDb(temporary.connectionString);
    oauth = createPublicMcpOAuth(db, config);
    const now = new Date();
    await db.insert(authUsers).values([
      { id: adminId, name: "Instance Admin", email: `${adminId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: memberId, name: "Company Member", email: `${memberId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: viewerId, name: "Company Viewer", email: `${viewerId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
    ]);
    await db.insert(instanceUserRoles).values({ userId: adminId, role: "instance_admin" });
    await db.insert(companies).values([
      { id: companyId, name: "Managed marker company", issuePrefix: `M${companyId.replaceAll("-", "").slice(0, 7)}`, requireBoardApprovalForNewAgents: false },
      { id: otherCompanyId, name: "Other marker company", issuePrefix: `O${otherCompanyId.replaceAll("-", "").slice(0, 7)}`, requireBoardApprovalForNewAgents: false },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: adminId, status: "active", membershipRole: "admin" },
      { companyId, principalType: "user", principalId: memberId, status: "active", membershipRole: "member" },
      { companyId, principalType: "user", principalId: viewerId, status: "active", membershipRole: "viewer" },
      { companyId: otherCompanyId, principalType: "user", principalId: adminId, status: "active", membershipRole: "member" },
    ]);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    vi.unstubAllEnvs();
  });

  beforeEach(async () => {
    await db.delete(instanceSettings);
    invalidateInstanceSettingsCache();
  });

  async function setOperatorManaged(value: boolean) {
    await instanceSettingsService(db).updateGeneral({ operatorManaged: value });
  }

  async function beginPersonalRequest(
    requestedCompanyId: string,
    options: { scope?: string } = {},
  ) {
    const verifier = randomBytes(32).toString("base64url");
    const challenge = createHash("sha256").update(verifier).digest("base64url");
    const client = await oauth.register({ client_name: "Test client", redirect_uris: [redirectUri] }, randomUUID());
    const requestId = (await oauth.authorize({
      client_id: client.client_id,
      redirect_uri: redirectUri,
      resource: config.resource,
      scope: options.scope ?? configureScope,
      state: "state",
      response_type: "code",
      code_challenge: challenge,
      code_challenge_method: "S256",
      company_id: requestedCompanyId,
    })).split("/").at(-1)!;
    return { client, requestId, verifier, challenge };
  }

  async function personalGrant(
    userId: string,
    requestedCompanyId: string,
    options: { allowWrites?: boolean; allowConfiguration?: boolean; scope?: string } = {},
  ) {
    const { client, requestId, verifier, challenge } = await beginPersonalRequest(requestedCompanyId, options);
    const consent = await oauth.consent(requestId, { type: "board", source: "session", userId }, {
      decision: "approve",
      companyId: requestedCompanyId,
      allowWrites: options.allowWrites ?? true,
      allowConfiguration: options.allowConfiguration ?? true,
    });
    const code = new URL(consent.redirectUrl).searchParams.get("code")!;
    const tokens = await oauth.token({
      grant_type: "authorization_code",
      client_id: client.client_id,
      redirect_uri: redirectUri,
      resource: config.resource,
      code,
      code_verifier: verifier,
    });
    return { client, tokens, requestId, verifier, challenge };
  }

  function createDispatch(seen: Request["actor"][] = []) {
    const api = express.Router();
    api.use(instanceServerMetricsRoutes({ snapshot: () => ({ ready: true }) } as never));
    api.patch("/agents/:id", (req, res) => {
      seen.push(req.actor);
      res.json({
        id: String(req.params.id),
        companyId: req.actor.companyIds?.[0] ?? companyId,
        name: "Agent",
        role: "general",
        title: "Updated",
        status: "idle",
        adapterType: "process",
        adapterConfig: {},
        runtimeConfig: {},
      });
    });
    return createMcpApiDispatch(api);
  }

  it("grants the person's instance administrator rights to a managed personal configure grant through the real grant and executor path", async () => {
    await setOperatorManaged(true);
    const f = await personalGrant(adminId, companyId);
    const principal = await oauth.authenticate(f.tokens.access_token);
    expect(principal.actor).toMatchObject({
      type: "board",
      source: "mcp_oauth",
      userId: adminId,
      companyIds: [companyId],
      isInstanceAdmin: true,
    });

    const seen: Request["actor"][] = [];
    const dispatch = createDispatch(seen);
    await expect(dispatch(principal, "GET", "/instance/server-metrics")).resolves.toEqual({ ready: true });

    const execute = createPublicMcpExecutor(db, oauth, dispatch);
    const agentId = randomUUID();
    await execute(f.tokens.access_token, "paperclip_update_agent", {
      companyId,
      agentId,
      requestId: randomUUID(),
      changes: { title: "Updated" },
    });
    expect(seen).toHaveLength(1);
    expect(seen[0]).toMatchObject({ type: "board", userId: adminId, companyIds: [companyId], isInstanceAdmin: true });
    const [logged] = await db.select().from(activityLog).where(and(
      eq(activityLog.action, "mcp.tool_called"),
      eq(activityLog.entityId, principal.grant.id),
    ));
    expect(logged).toMatchObject({ actorId: adminId, details: { operation: "paperclip_update_agent" } });
  });

  it("lists the instance administrator consent notice only for a managed personal configure request by an instance administrator", async () => {
    await setOperatorManaged(true);
    const pending = await beginPersonalRequest(companyId);
    const actor: Request["actor"] = { type: "board", source: "session", userId: adminId };
    const described = await oauth.describeRequest(pending.requestId, actor, null);
    expect(described).toMatchObject({ requestedConfigure: true, instanceAdminRights: true });
    expect(await oauth.describeRequest(pending.requestId, { type: "board", source: "session", userId: memberId }, null))
      .toMatchObject({ instanceAdminRights: false });

    const deviceClient = await oauth.register({
      client_name: "Device client",
      redirect_uris: [],
      grant_types: [DEVICE_GRANT, "refresh_token"],
      response_types: [],
    }, randomUUID());
    const codes = await oauth.deviceAuthorize({
      client_id: deviceClient.client_id,
      resource: config.resource,
      scope: configureScope,
      company_id: companyId,
    }, randomUUID());
    expect(await oauth.describeDevice(codes.user_code, actor)).toMatchObject({ requestedConfigure: true, instanceAdminRights: true });
    expect(await oauth.describeDevice(codes.user_code, { type: "board", source: "session", userId: memberId }))
      .toMatchObject({ instanceAdminRights: false });

    await setOperatorManaged(false);
    expect((await oauth.describeRequest(pending.requestId, actor, null)).instanceAdminRights ?? false).toBe(false);
  });

  it("keeps unmarked instances at base behavior exactly", async () => {
    await setOperatorManaged(false);
    const f = await personalGrant(adminId, companyId);
    const principal = await oauth.authenticate(f.tokens.access_token);
    expect(principal.actor).toMatchObject({ type: "board", source: "mcp_oauth", userId: adminId, companyIds: [companyId], isInstanceAdmin: false });

    const seen: Request["actor"][] = [];
    const dispatch = createDispatch(seen);
    await expect(dispatch(principal, "GET", "/instance/server-metrics")).rejects.toMatchObject({ status: 403 });
    expect(dispatch).toBeTypeOf("function");
    await expect(dispatch(principal, "GET", "/instance/server-metrics")).rejects.toBeInstanceOf(McpApiError);

    const execute = createPublicMcpExecutor(db, oauth, dispatch);
    await execute(f.tokens.access_token, "paperclip_update_agent", {
      companyId,
      agentId: randomUUID(),
      requestId: randomUUID(),
      changes: { title: "Updated" },
    });
    expect(seen[0]).toMatchObject({ type: "board", userId: adminId, companyIds: [companyId], isInstanceAdmin: false });
  });

  it("leaves a non-administrator unchanged on a managed instance", async () => {
    await setOperatorManaged(true);
    const f = await personalGrant(memberId, companyId);
    const principal = await oauth.authenticate(f.tokens.access_token);
    expect(principal.actor).toMatchObject({ type: "board", source: "mcp_oauth", userId: memberId, companyIds: [companyId], isInstanceAdmin: false });
    const dispatch = createDispatch();
    await expect(dispatch(principal, "GET", "/instance/server-metrics")).rejects.toMatchObject({ status: 403 });
    const pending = await beginPersonalRequest(companyId);
    expect((await oauth.describeRequest(pending.requestId, { type: "board", source: "session", userId: memberId }, null)).instanceAdminRights ?? false).toBe(false);
  });

  it("does not lend administrator rights to a grant without paperclip:configure", async () => {
    await setOperatorManaged(true);
    const f = await personalGrant(adminId, companyId, {
      scope: "paperclip:read paperclip:write offline_access",
      allowConfiguration: false,
    });
    const principal = await oauth.authenticate(f.tokens.access_token);
    expect(principal.actor).toMatchObject({ type: "board", source: "mcp_oauth", userId: adminId, companyIds: [companyId], isInstanceAdmin: false });
    const dispatch = createDispatch();
    await expect(dispatch(principal, "GET", "/instance/server-metrics")).rejects.toMatchObject({ status: 403 });
    const pending = await beginPersonalRequest(companyId, { scope: "paperclip:read paperclip:write offline_access" });
    expect((await oauth.describeRequest(pending.requestId, { type: "board", source: "session", userId: adminId }, null)).instanceAdminRights ?? false).toBe(false);
  });

  it("keeps a viewer membership refused as on base even for an instance administrator", async () => {
    await setOperatorManaged(true);
    const f = await personalGrant(adminId, companyId);
    const pending = await beginPersonalRequest(companyId);
    try {
      await db.update(companyMemberships).set({ membershipRole: "viewer" })
        .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, adminId)));
      const principal = await oauth.authenticate(f.tokens.access_token);
      expect(principal.actor).toMatchObject({ type: "board", source: "mcp_oauth", userId: adminId, companyIds: [companyId], isInstanceAdmin: false });
      const seen: Request["actor"][] = [];
      const dispatch = createDispatch(seen);
      await expect(dispatch(principal, "GET", "/instance/server-metrics")).rejects.toMatchObject({ status: 403 });
      const execute = createPublicMcpExecutor(db, oauth, dispatch);
      await expect(execute(f.tokens.access_token, "paperclip_update_agent", {
        companyId,
        agentId: randomUUID(),
        requestId: randomUUID(),
        changes: { title: "Updated" },
      })).rejects.toThrow("permission");
      expect(seen).toHaveLength(0);
      expect((await oauth.describeRequest(pending.requestId, { type: "board", source: "session", userId: adminId }, null)).instanceAdminRights ?? false).toBe(false);
    } finally {
      await db.update(companyMemberships).set({ membershipRole: "admin" })
        .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, adminId)));
    }
  });

  it("keeps revoked and expired grants refused on a managed instance", async () => {
    await setOperatorManaged(true);
    const revoked = await personalGrant(adminId, companyId);
    const revokedPrincipal = await oauth.authenticate(revoked.tokens.access_token);
    await oauth.revokeConnection(revokedPrincipal.grant.id, adminId);
    await expect(oauth.authenticate(revoked.tokens.access_token)).rejects.toMatchObject({ status: 401, code: "invalid_token" });

    const expired = await personalGrant(adminId, companyId);
    await db.update(mcpOauthTokens).set({ expiresAt: new Date(0) })
      .where(eq(mcpOauthTokens.tokenHash, hashMcpSecret(expired.tokens.access_token)));
    await expect(oauth.authenticate(expired.tokens.access_token)).rejects.toMatchObject({ status: 401, code: "invalid_token" });
  });

  it("leaves an agent-purpose grant unchanged on a managed instance", async () => {
    await setOperatorManaged(true);
    await instanceSettingsService(db).updateExperimental({ enableOpenAiDot: true });
    const agentOAuth = createPublicMcpOAuth(db, agentConfig);
    const verifier = randomBytes(32).toString("base64url");
    const challenge = createHash("sha256").update(verifier).digest("base64url");
    const client = await agentOAuth.register({ client_name: "Test agent client", redirect_uris: [redirectUri] }, randomUUID());
    const requestId = (await agentOAuth.authorize({
      client_id: client.client_id,
      redirect_uri: redirectUri,
      resource: agentConfig.resource,
      scope: "paperclip:agent offline_access",
      state: "state",
      response_type: "code",
      code_challenge: challenge,
      code_challenge_method: "S256",
      company_id: companyId,
    })).split("/").at(-1)!;
    const consent = await agentOAuth.consent(requestId, { type: "board", source: "session", userId: adminId }, {
      decision: "approve",
      companyId,
      allowWrites: false,
      allowConfiguration: false,
    });
    const tokens = await agentOAuth.token({
      grant_type: "authorization_code",
      client_id: client.client_id,
      redirect_uri: redirectUri,
      resource: agentConfig.resource,
      code: new URL(consent.redirectUrl).searchParams.get("code")!,
      code_verifier: verifier,
    });
    const principal = await agentOAuth.authenticate(tokens.access_token);
    expect(principal.grant.purpose).toBe("agent");
    expect(principal.actor).toMatchObject({ type: "none", source: "mcp_oauth", companyId });
    expect(principal.actor.isInstanceAdmin).toBeUndefined();
  });
});
