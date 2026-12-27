import { randomUUID } from "node:crypto";
import express from "express";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, chatConversations, chatEndpoints, chatVoiceInboundCalls, chatVoicePhoneLines, chatVoiceSessions, companies, companyMemberships,
  connectionGrants, createDb, issues, toolApplications, toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { companySkillRoutes } from "../routes/company-skills.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { resolveManagedGitHubIdentitySelection } from "../services/git-credentials.js";
import { connectionInventory } from "../services/heartbeat/connection-availability.fork.js";
import { toolAccessService } from "../services/tool-access.js";
import { currentVoiceCredentialFingerprint, voiceSessionStore } from "../services/voice/voice-session-store.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// What an edit or a reconnect takes off a connection stays on one revoked
// organization grant of it, which never authorized anybody. Some readers also
// look at revoked grants, to tell an access that ended from none at all. Each
// case replaces a connection's key through the edit route and then asks one
// reader what it asked before: the answer stays the same. Once a person then
// revokes the shared grant, each refuses as it does without a replaced key.

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

const USER = "board-user";
const synthetic = () => `synthetic-${randomUUID()}`;
const secretRef = (secretId: string, configPath: string) => ({ secretId, configPath, versionSelector: "latest" as const, required: true });

describeEmbeddedPostgres("readers of revoked grants leave out the one that keeps what was taken off a connection", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-taken-off-refs-grant-");
    db = createDb(tempDb.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  type Actor = Express.Request["actor"];
  function routes(router: express.Router, actor: Partial<Actor> = {}) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: USER, userName: "Board User", userEmail: null, isInstanceAdmin: true, source: "local_implicit", ...actor } as Actor;
      next();
    });
    app.use("/api", router);
    app.use(errorHandler);
    return app;
  }
  const secrets = () => routes(secretRoutes(db));
  const tools = () => routes(toolAccessRoutes(db));

  async function companyWithAgent() {
    const [company] = await db.insert(companies).values({ name: `Taken off ${randomUUID()}`, issuePrefix: `TO${randomUUID().slice(0, 6).toUpperCase()}` }).returning();
    await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: USER, status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({
      companyId: company!.id, name: `Agent ${randomUUID()}`, role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();
    return { companyId: company!.id, agentId: agent!.id };
  }

  async function createSecret(companyId: string) {
    const created = await request(secrets()).post(`/api/companies/${companyId}/secrets`)
      .send({ name: `Key ${randomUUID()}`, key: `hand_made_${randomUUID().replace(/-/g, "")}`, provider: "local_encrypted", value: synthetic() });
    expect(created.status, JSON.stringify(created.body?.error ?? null)).toBe(201);
    return created.body.id as string;
  }

  // A connection as a release before grants left it: it has none, and its own refs name the key.
  async function connectionWithoutGrant(companyId: string, configPath: string, values: Partial<typeof toolConnections.$inferInsert>) {
    const [application] = await db.insert(toolApplications).values({
      companyId, applicationKey: `earlier:${randomUUID()}`, name: `App ${randomUUID()}`, type: values.transport === "voice" ? "chat" : "mcp_http", status: "active",
    }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId, applicationId: application!.id, name: "App", uid: `earlier/${randomUUID()}`, transport: "mcp_remote", authKind: "api_key",
      credentialPolicy: "shared", status: "active", enabled: true, credentialSecretRefs: [secretRef(await createSecret(companyId), configPath)], ...values,
    }).returning();
    return connection!.id;
  }

  // A person revokes the connection's shared grant, as its page does.
  async function revokeShared(connectionId: string) {
    const [shared] = await db.select().from(connectionGrants).where(and(eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.isDefault, true)));
    const revoked = await request(tools()).delete(`/api/tool-connections/${connectionId}/grants/${shared!.id}`);
    expect(revoked.status, JSON.stringify(revoked.body?.error ?? null)).toBe(200);
    return shared!.id;
  }

  // The active default grant that a release since then gives a connection, with the refs its calls use.
  async function shareConnection(companyId: string, connectionId: string) {
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    const [shared] = await db.insert(connectionGrants).values({
      companyId, connectionId, kind: "organization", status: "active", isDefault: true, credentialSecretRefs: connection!.credentialSecretRefs,
    }).returning();
    return shared!.id;
  }

  const install = (companyId: string, connectionId: string, agentId: string) =>
    db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId });

  // Replaces the key through the edit route, and checks that the earlier one stands on the connection's marked grant.
  async function replaceKey(companyId: string, connectionId: string, configPath: string) {
    const [before] = await db.select({ refs: toolConnections.credentialSecretRefs }).from(toolConnections).where(eq(toolConnections.id, connectionId));
    const next = await createSecret(companyId);
    const edited = await request(tools()).patch(`/api/tool-connections/${connectionId}`).send({ credentialSecretRefs: [secretRef(next, configPath)] });
    expect(edited.status, JSON.stringify(edited.body?.error ?? null)).toBe(200);
    const kept = (await db.select().from(connectionGrants).where(and(eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.status, "revoked"))));
    expect(kept.map((grant) => ({ mark: grant.providerTenant, secretIds: grant.credentialSecretRefs.map((ref) => ref.secretId) })))
      .toEqual([{ mark: { keepsTakenOffRefs: true }, secretIds: before!.refs.map((ref) => ref.secretId) }]);
    return next;
  }

  it("a shared GitHub App whose private key was replaced is still the agent's one GitHub account, until the shared grant is revoked", async () => {
    const { companyId, agentId } = await companyWithAgent();
    const path = "credentials.privateKey";
    const connectionId = await connectionWithoutGrant(companyId, path, { config: {
      url: "https://api.githubcopilot.com/mcp/", sourceTemplateKey: "github", connectionMethodKey: "app-installation",
      methodConfig: { version: "1", appId: "1234", installationId: "5678", repositories: "acme/one", permissionProfile: "author" },
    } });
    const active = await shareConnection(companyId, connectionId);
    const [{ refs }] = await db.select({ refs: toolConnections.credentialSecretRefs }).from(toolConnections).where(eq(toolConnections.id, connectionId)) as [{ refs: ReturnType<typeof secretRef>[] }];
    await install(companyId, connectionId, agentId);
    const account = async () => {
      const { grant, error } = await resolveManagedGitHubIdentitySelection(db, companyId, { agentId, responsibleUserId: USER });
      return { grantId: grant?.id, keys: grant?.credentialSecretRefs.map((ref) => ref.secretId), error };
    };
    expect(await account()).toEqual({ grantId: active, keys: refs.map((ref) => ref.secretId), error: undefined });
    const next = await replaceKey(companyId, connectionId, path);
    expect(await account()).toEqual({ grantId: active, keys: [next], error: undefined });
    await revokeShared(connectionId);
    const ended = await account();
    expect(ended.grantId).toBeUndefined();
    expect(ended.error).toMatch(/GitHub/);
  });

  it.each(["kept", "replaced"] as const)("an app whose key was %s stays on record for the agent after its shared grant is revoked", async (key) => {
    const { companyId, agentId } = await companyWithAgent();
    const path = "credentials.authorization";
    const created = await request(tools()).post(`/api/companies/${companyId}/tools/connections`).send({
      name: `App ${randomUUID()}`, transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true, config: { url: "http://127.0.0.1:9/mcp" },
      agentInstructions: { enabled: true, text: "Use the ledger." }, credentialSecretRefs: [secretRef(await createSecret(companyId), path)],
    });
    expect(created.status, JSON.stringify(created.body?.error ?? null)).toBe(201);
    const connectionId = created.body.id as string;
    await install(companyId, connectionId, agentId);
    if (key === "replaced") await replaceKey(companyId, connectionId, path);
    const [shared] = await db.select().from(connectionGrants).where(and(eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.isDefault, true)));
    const onRecord = async () => (await connectionInventory(db, { companyId, agentId, responsibleUserId: null })).get(connectionId)?.source.grantId;
    expect(await onRecord()).toBe(shared!.id);
    await revokeShared(connectionId);
    expect(await onRecord()).toBe(shared!.id);
  });

  const githubToken = { config: { url: "https://api.githubcopilot.com/mcp/", sourceTemplateKey: "github" } };
  const mayRead = (companyId: string, connectionId: string) => toolAccessService(db).githubReadGrantIds(companyId, connectionId, USER)
    .then((ids) => ids, (error: { status?: number }) => error.status);

  it("a shared GitHub token connection from before grants can still be read once its key was replaced", async () => {
    const { companyId } = await companyWithAgent();
    const connectionId = await connectionWithoutGrant(companyId, "credentials.authorization", githubToken);
    expect(await mayRead(companyId, connectionId)).toEqual([null]);
    await replaceKey(companyId, connectionId, "credentials.authorization");
    expect(await mayRead(companyId, connectionId)).toEqual([null]);
  });

  it.each(["kept", "replaced"] as const)("a shared GitHub token connection whose key was %s can be neither read nor listed once a person revoked its shared grant", async (key) => {
    const { companyId } = await companyWithAgent();
    const connectionId = await connectionWithoutGrant(companyId, "credentials.authorization", githubToken);
    const shared = await shareConnection(companyId, connectionId);
    if (key === "replaced") await replaceKey(companyId, connectionId, "credentials.authorization");
    expect(await mayRead(companyId, connectionId)).toEqual([shared]);
    await revokeShared(connectionId);
    expect(await mayRead(companyId, connectionId)).toBe(403);
    const listed = await request(routes(companySkillRoutes(db))).get(`/api/companies/${companyId}/skill-sources/repositories`);
    expect({ status: listed.status, connections: listed.body.connections, connectionCount: listed.body.connectionCount }).toEqual({ status: 200, connections: [], connectionCount: 0 });
  });

  it("the repository list still counts a shared GitHub token connection from before grants once its key was replaced", async () => {
    const { companyId } = await companyWithAgent();
    const path = "credentials.authorization";
    const connectionId = await connectionWithoutGrant(companyId, path, githubToken);
    const [{ refs }] = await db.select({ refs: toolConnections.credentialSecretRefs }).from(toolConnections).where(eq(toolConnections.id, connectionId)) as [{ refs: ReturnType<typeof secretRef>[] }];
    await db.update(toolConnections).set({
      credentialRefs: [{ name: path, secretId: refs[0]!.secretId, version: "latest", placement: "header", key: "Authorization", prefix: "Bearer " }],
    }).where(eq(toolConnections.id, connectionId));
    // The key is switched off, so the list stops before it asks GitHub anything: it counts the connection and says that it failed.
    const listed = async (secretId: string) => {
      const off = await request(secrets()).patch(`/api/secrets/${secretId}`).send({ status: "disabled" });
      expect(off.status, JSON.stringify(off.body?.error ?? null)).toBe(200);
      const { status, body } = await request(routes(companySkillRoutes(db))).get(`/api/companies/${companyId}/skill-sources/repositories`);
      return { status, connections: body.connections?.map((entry: { id: string }) => entry.id), connectionCount: body.connectionCount, failedConnectionCount: body.failedConnectionCount };
    };
    const counted = { status: 200, connections: [connectionId], connectionCount: 1, failedConnectionCount: 1 };
    expect(await listed(refs[0]!.secretId)).toEqual(counted);
    expect(await listed(await replaceKey(companyId, connectionId, path))).toEqual(counted);
  });

  it("access stays refused after an agent revoked the shared grant and that agent was deleted", async () => {
    const { companyId, agentId } = await companyWithAgent();
    const connectionId = await connectionWithoutGrant(companyId, "credentials.authorization", githubToken);
    const [{ refs }] = await db.select({ refs: toolConnections.credentialSecretRefs }).from(toolConnections).where(eq(toolConnections.id, connectionId)) as [{ refs: ReturnType<typeof secretRef>[] }];
    const [shared] = await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", status: "active", isDefault: true, credentialSecretRefs: refs }).returning();
    expect(await mayRead(companyId, connectionId)).toEqual([shared!.id]);
    await toolAccessService(db).revokeConnectionGrant(connectionId, shared!.id, { actorType: "agent", actorId: agentId });
    expect(await mayRead(companyId, connectionId)).toBe(403);
    await db.delete(agents).where(eq(agents.id, agentId));
    const [after] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, shared!.id));
    expect(after).toMatchObject({ status: "revoked", revokedByUserId: null, revokedByAgentId: null });
    expect(await mayRead(companyId, connectionId)).toBe(403);
    // Nor once a key was replaced beside it: only the marked grant is left out.
    const edited = await request(tools()).patch(`/api/tool-connections/${connectionId}`).send({ credentialSecretRefs: [secretRef(await createSecret(companyId), "credentials.authorization")] });
    expect(edited.status, JSON.stringify(edited.body?.error ?? null)).toBe(200);
    expect(await mayRead(companyId, connectionId)).toBe(403);
    const grants = await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId));
    expect(grants.map((grant) => grant.providerTenant?.keepsTakenOffRefs ?? false).sort()).toEqual([false, true]);
  });

  it("a request that sends the mark is refused and stores nothing", async () => {
    const { companyId } = await companyWithAgent();
    const connectionId = await connectionWithoutGrant(companyId, "credentials.authorization", { config: { url: "http://127.0.0.1:9/mcp" } });
    const add = async (providerTenant: Record<string, unknown>) => (await request(tools()).post(`/api/tool-connections/${connectionId}/grants/installations`)
      .send({ providerTenant, credentialSecretRefs: [] })).status;
    const stored = async () => (await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId))).map((grant) => grant.providerTenant);
    expect(await add({ name: "Acme", keepsTakenOffRefs: true })).toBe(400);
    expect(await stored()).toEqual([]);
    expect(await add({ name: "Acme" })).toBe(201);
    expect(await stored()).toEqual([{ name: "Acme" }]);
  });

  // The app's page takes the default organization grant, or else any, for the
  // shared credential it shows.
  it("the page of an app from before grants shows no ended credential once its key was replaced", async () => {
    const { companyId } = await companyWithAgent();
    const connectionId = await connectionWithoutGrant(companyId, "credentials.authorization", { config: { url: "http://127.0.0.1:9/mcp" } });
    const shown = async () => {
      const listed = await request(tools()).get(`/api/tool-connections/${connectionId}/grants`);
      expect(listed.status, JSON.stringify(listed.body?.error ?? null)).toBe(200);
      return listed.body.grants.map((grant: { kind: string; status: string; isDefault: boolean }) => [grant.kind, grant.status, grant.isDefault]);
    };
    expect(await shown()).toEqual([]);
    await replaceKey(companyId, connectionId, "credentials.authorization");
    expect(await shown()).toEqual([]);
    await shareConnection(companyId, connectionId);
    await revokeShared(connectionId);
    // A share that a person revoked is shown. But for the mark, its row looks like the one left out.
    expect(await shown()).toEqual([["organization", "revoked", false]]);
  });

  it("a sign-in app that nobody signed in to still waits for its first sign-in once a token was taken off it, and a cancel removes it", async () => {
    const { companyId } = await companyWithAgent();
    const created = await request(tools()).post(`/api/companies/${companyId}/tools/connections`).send({
      name: `App ${randomUUID()}`, transport: "mcp_remote", authKind: "oauth", credentialPolicy: "shared", status: "draft", enabled: false,
      config: { url: "http://127.0.0.1:9/mcp" }, credentialSecretRefs: [secretRef(await createSecret(companyId), "oauth.access_token")],
    });
    expect(created.status, JSON.stringify(created.body?.error ?? null)).toBe(201);
    const connectionId = created.body.id as string;
    const waits = async () => {
      const read = await request(tools()).get(`/api/tool-connections/${connectionId}`);
      const listed = await request(tools()).get(`/api/companies/${companyId}/tools/connections`);
      return [read.body.firstSignInPending ?? false, listed.body.connections.find((entry: { id: string }) => entry.id === connectionId).firstSignInPending ?? false];
    };
    expect(await waits()).toEqual([false, false]);
    expect((await request(tools()).patch(`/api/tool-connections/${connectionId}`).send({ credentialSecretRefs: [] })).status).toBe(200);
    const waiting = await waits();
    const cancelled = await request(tools()).post(`/api/tool-connections/${connectionId}/sign-in/cancel`).send({});
    expect({ waiting, cancelled: cancelled.status, removed: cancelled.body.abandoned }).toEqual({ waiting: [true, true], cancelled: 200, removed: true });
  });

  // An AI account's key stands on its grant, and some of its readers take the
  // first organization grant they find. The general reconnect route takes an
  // account of an AI plugin, which is in no catalog, and writes a header key.
  it("a shared AI account never gets such a grant, whatever the general reconnect route replaces on it", async () => {
    const { companyId, agentId } = await companyWithAgent();
    const service = aiConnectionService(db);
    const account = await service.save(companyId, USER, {
      provider: "openai", method: "api_key", ownership: "shared", name: `Account ${randomUUID()}`, apiKey: synthetic(), allAgents: true, agentIds: [],
      routing: { kind: "plugin", pluginKey: "acme.ai", protocol: "chat", auth: "bearer", models: [{ id: "model" }] },
    } as Parameters<typeof service.save>[2], synthetic());
    const reconnect = async () => {
      const answer = await request(tools()).post(`/api/tool-connections/${account.connectionId}/reconnect`).send({ credentialValues: { "credentials.authorization": synthetic() } });
      const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, account.connectionId));
      return { status: answer.status, secretId: connection!.credentialSecretRefs[0]!.secretId };
    };
    const first = await reconnect();
    // Something else uses the key that this wrote, so the next reconnect replaces it instead of rotating it.
    const bound = await request(routes(agentRoutes(db))).patch(`/api/agents/${agentId}`).send({ adapterConfig: { env: { KEY: { type: "secret_ref", secretId: first.secretId, version: "latest" } } } });
    expect(bound.status, JSON.stringify(bound.body?.error ?? null)).toBe(200);
    const second = await reconnect();
    expect(second).toEqual({ status: first.status, secretId: expect.not.stringMatching(first.secretId) });
    const grants = await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, account.connectionId));
    expect(grants.map((grant) => [grant.id, grant.kind, grant.status])).toEqual([[account.grantId, "organization", "active"]]);
    const listed = (await service.list(companyId, USER)).map((entry) => entry.grantId);
    expect(listed).toEqual([account.grantId]);
  });

  // A phone channel from before grants runs on its connection's own key. Any
  // grant on it would decide who may use it.
  async function voiceChannel() {
    const { companyId, agentId } = await companyWithAgent();
    const connectionId = await connectionWithoutGrant(companyId, "speko.apiKey", { transport: "voice", connectionPurpose: "channel", config: { provider: "speko" }, transportConfig: {} });
    const [endpoint] = await db.insert(chatEndpoints).values({
      companyId, connectionId, provider: "speko", publicId: randomUUID(), assignedAgentId: agentId, status: "active",
      setup: { step: "complete", runtimeGeneration: 1 } as unknown as (typeof chatEndpoints.$inferInsert)["setup"],
    }).returning();
    return { companyId, agentId, connectionId, endpointId: endpoint!.id, store: voiceSessionStore(db, { allowLocalBoard: false }) };
  }
  type Channel = Awaited<ReturnType<typeof voiceChannel>>;

  async function taskWithConversation({ companyId, agentId, endpointId }: Channel, values: Partial<typeof issues.$inferInsert> = {}) {
    const issueId = values.id ?? randomUUID(), conversationId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Call", status: "in_progress", assigneeAgentId: agentId, ...values });
    await db.insert(chatConversations).values({
      id: conversationId, companyId, endpointId, issueId, externalConversationId: `speko:${conversationId}`, externalThreadId: `speko:${conversationId}`, externalLabel: "Voice", isDirectMessage: true,
    });
    return { issueId, conversationId };
  }

  async function call(channel: Channel) {
    const binding = await taskWithConversation(channel);
    const { created } = await channel.store.reserve({
      companyId: channel.companyId, endpointId: channel.endpointId, caller: { id: USER, authority: "member" }, idempotencyKey: randomUUID(),
      requestFingerprint: "request", maxDurationSeconds: 600, prepareBinding: async () => binding,
    });
    return created;
  }

  const guestLine = ({ companyId, endpointId }: Channel) =>
    db.insert(chatVoicePhoneLines).values({ companyId, endpointId, providerNumberId: randomUUID(), phoneNumber: "+12015550123", enabled: true, guestIntake: true });

  // A call that was let in for one low-trust task of its own.
  async function admitted(channel: Channel) {
    const { companyId, agentId, endpointId, connectionId } = channel;
    const issueId = randomUUID(), preset = "low_trust_review" as const;
    const { conversationId } = await taskWithConversation(channel, {
      id: issueId, originKind: "chat_channel", originId: endpointId, sourceTrust: { preset, disposition: "quarantined" } as (typeof issues.$inferInsert)["sourceTrust"],
      executionPolicy: { mode: "normal", commentRequired: true, stages: [], authorizationPolicy: { trustPreset: preset, trustBoundary: {
        mode: preset, companyId, rootIssueId: issueId, issueIds: [issueId], allowedAgentIds: [agentId], allowedToolClasses: [], allowedSecretBindingIds: [],
      } } } as unknown as (typeof issues.$inferInsert)["executionPolicy"],
      executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: { type: "cloud_sandbox" } } as (typeof issues.$inferInsert)["executionWorkspaceSettings"],
    });
    const [{ refs }] = await db.select({ refs: toolConnections.credentialSecretRefs }).from(toolConnections).where(eq(toolConnections.id, connectionId)) as [{ refs: (typeof toolConnections.$inferSelect)["credentialSecretRefs"] }];
    const callId = randomUUID(), sessionId = randomUUID();
    const shared = {
      companyId, endpointId, providerSessionId: randomUUID(), generation: 1, credentialFingerprint: await db.transaction((tx) => currentVoiceCredentialFingerprint(tx, companyId, refs)),
      toolTokenHash: "a".repeat(64), requestFingerprint: "request", expiresAt: new Date(Date.now() + 600_000),
    };
    await db.insert(chatVoiceSessions).values({ ...shared, id: sessionId, conversationId, issueId, assignedAgentId: agentId, callerId: `guest:${callId}`, callerAuthority: "guest_intake", mode: "inbound_phone", state: "active", idempotencyKey: randomUUID() });
    await db.insert(chatVoiceInboundCalls).values({ ...shared, id: callId, state: "guest_intake", approvalCode: "123456", intakeIssueId: issueId, sessionId });
    const { task } = await db.transaction((tx) => channel.store.authorizeSession(tx, companyId, sessionId));
    return task.id === issueId;
  }

  it("a member can still start a call on a phone channel from before grants once its key was replaced", async () => {
    const channel = await voiceChannel();
    expect(await call(channel)).toBe(true);
    await replaceKey(channel.companyId, channel.connectionId, "speko.apiKey");
    expect(await call(channel)).toBe(true);
  });

  // Once a phone channel has a shared grant, that grant and an install decide.
  it.each(["kept", "replaced"] as const)("a phone channel whose key was %s refuses members and guests once a person revoked its shared grant", async (key) => {
    const channel = await voiceChannel();
    const { companyId, agentId, connectionId } = channel;
    await shareConnection(companyId, connectionId);
    await install(companyId, connectionId, agentId);
    await guestLine(channel);
    if (key === "replaced") await replaceKey(companyId, connectionId, "speko.apiKey");
    expect([await call(channel), await admitted(channel)]).toEqual([true, true]);
    await revokeShared(connectionId);
    await expect(call(channel)).rejects.toThrow("You no longer have access to this voice connection's credential");
    await expect(admitted(channel)).rejects.toThrow("The company phone credential grant is unavailable");
  });

  it("a guest's phone call on such a channel still reaches its own task once the key was replaced", async () => {
    const channel = await voiceChannel();
    await guestLine(channel);
    expect(await admitted(channel)).toBe(true);
    await replaceKey(channel.companyId, channel.connectionId, "speko.apiKey");
    expect(await admitted(channel)).toBe(true);
  });
});
