// test-budget:allow-standalone-db: fork-only real-Postgres case for the operator operations of the public MCP catalogue through real routes and the real executor.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, inArray } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  environments,
  heartbeatRunEvents,
  heartbeatRuns,
  instanceUserRoles,
  mcpMutationReceipts,
  principalPermissionGrants,
  userCompanyPreferences,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createPublicMcpOAuth } from "../services/public-mcp/oauth.js";
import { createMcpApiDispatch, createPublicMcpExecutor } from "../services/public-mcp/capabilities.js";
import { McpCapabilityError } from "../services/public-mcp/contracts.js";
import { grantsForHumanRole } from "../services/company-member-roles.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { boardMutationGuard } from "../middleware/board-mutation-guard.js";
import { agentRoutes } from "../routes/agents.js";
import { accessRoutes } from "../routes/access.js";
import { publicMcpIngressRoutes } from "../routes/public-mcp.js";
import { secretRoutes } from "../routes/secrets.js";
import { environmentRoutes } from "../routes/environments.js";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

const config = { origin: "https://paperclip.example", resource: "https://paperclip.example/mcp/paperclip" };
const redirectUri = "https://client.example/callback";
const configureScope = "paperclip:read paperclip:write paperclip:configure offline_access";

const newOperationNames = [
  "paperclip_list_runs",
  "paperclip_get_run",
  "paperclip_list_run_events",
  "paperclip_read_run_log",
  "paperclip_pause_agent",
  "paperclip_resume_agent",
  "paperclip_terminate_agent",
  "paperclip_list_invites",
  "paperclip_create_invite",
  "paperclip_revoke_invite",
  "paperclip_update_member_role",
  "paperclip_list_secrets",
  "paperclip_create_secret",
  "paperclip_rotate_secret",
  "paperclip_list_environments",
  "paperclip_get_environment",
  "paperclip_update_environment",
  "paperclip_get_instance_settings",
  "paperclip_update_instance_settings",
];

suite("public MCP operator operations", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  let oauth!: ReturnType<typeof createPublicMcpOAuth>;
  let execute!: ReturnType<typeof createPublicMcpExecutor>;
  let adminToken = "";
  let secondAdminToken = "";
  let memberToken = "";
  let runLogDir = "";
  const companyId = randomUUID();
  const otherCompanyId = randomUUID();
  const adminId = `admin-${randomUUID()}`;
  const memberId = `member-${randomUUID()}`;
  const targetMemberUserId = `target-${randomUUID()}`;
  const otherAgentOwnerId = `other-${randomUUID()}`;
  const runAgentId = randomUUID();
  const runId = randomUUID();
  const environmentId = randomUUID();
  let targetMemberId = "";
  let logRef = "";

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    runLogDir = await mkdtemp(join(tmpdir(), "mcp-operator-logs-"));
    vi.stubEnv("RUN_LOG_BASE_PATH", runLogDir);
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-public-mcp-operator-operations-");
    db = createDb(temporary.connectionString);
    oauth = createPublicMcpOAuth(db, config);
    const now = new Date();
    await db.insert(authUsers).values([
      { id: adminId, name: "Instance Admin", email: `${adminId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: memberId, name: "Company Operator", email: `${memberId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: targetMemberUserId, name: "Target Operator", email: `${targetMemberUserId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: otherAgentOwnerId, name: "Agent Owner", email: `${otherAgentOwnerId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
    ]);
    await db.insert(instanceUserRoles).values({ userId: adminId, role: "instance_admin" });
    await db.insert(companies).values([
      { id: companyId, name: "Operator Operations", issuePrefix: `L${companyId.replaceAll("-", "").slice(0, 7)}`, requireBoardApprovalForNewAgents: false },
      { id: otherCompanyId, name: "Other Company", issuePrefix: `O${otherCompanyId.replaceAll("-", "").slice(0, 7)}`, requireBoardApprovalForNewAgents: false },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: adminId, status: "active", membershipRole: "admin" },
      { companyId, principalType: "user", principalId: memberId, status: "active", membershipRole: "operator" },
      { companyId, principalType: "user", principalId: targetMemberUserId, status: "active", membershipRole: "operator" },
      { companyId: otherCompanyId, principalType: "user", principalId: adminId, status: "active", membershipRole: "operator" },
    ]);
    const [targetMembership] = await db.select().from(companyMemberships).where(and(
      eq(companyMemberships.companyId, companyId),
      eq(companyMemberships.principalId, targetMemberUserId),
    ));
    targetMemberId = targetMembership!.id;
    await db.insert(principalPermissionGrants).values([
      ...grantsForHumanRole("owner").map((grant) => ({ companyId, principalType: "user", principalId: adminId, permissionKey: grant.permissionKey, scope: grant.scope ?? undefined })),
      ...grantsForHumanRole("operator").map((grant) => ({ companyId, principalType: "user", principalId: memberId, permissionKey: grant.permissionKey, scope: grant.scope ?? undefined })),
    ]);
    await db.insert(agents).values([
      { id: runAgentId, companyId, name: "Run Agent", status: "idle", createdByUserId: adminId, adapterConfig: {}, runtimeConfig: {} },
    ]);
    await db.insert(environments).values({
      id: environmentId,
      name: "Operator Environment",
      driver: "ssh",
      status: "active",
      config: { region: "eu" },
      envVars: { PLAINTEXT_ENV_VALUE: "environment-value-sentinel" },
    });
    logRef = `${companyId}/${runAgentId}/${runId}.ndjson`;
    const logLine = '{"seq":1,"stream":"stdout","ts":"2026-01-01T00:00:00Z","chunk":"operator-log-line"}\n';
    const logFile = join(runLogDir, logRef);
    await mkdir(join(runLogDir, companyId, runAgentId), { recursive: true });
    await writeFile(logFile, logLine);
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId: runAgentId,
      scopeKind: "company",
      invocationSource: "on_demand",
      status: "succeeded",
      startedAt: now,
      finishedAt: now,
      logStore: "local_file",
      logRef,
      logBytes: Buffer.byteLength(logLine),
      logSha256: createHash("sha256").update(logLine).digest("hex"),
      runtimeMode: "legacy",
    });
    await db.insert(heartbeatRunEvents).values({
      companyId,
      runId,
      agentId: runAgentId,
      seq: 1,
      eventType: "log",
      stream: "stdout",
      level: "info",
      message: "operator event line",
      payload: { text: "operator event payload" },
    });
    await instanceSettingsService(db).updateGeneral({ operatorManaged: true });

    async function personalGrant(userId: string) {
      const verifier = randomBytes(32).toString("base64url");
      const challenge = createHash("sha256").update(verifier).digest("base64url");
      const client = await oauth.register({ client_name: "Test client", redirect_uris: [redirectUri] }, randomUUID());
      const requestId = (await oauth.authorize({
        client_id: client.client_id,
        redirect_uri: redirectUri,
        resource: config.resource,
        scope: configureScope,
        state: "state",
        response_type: "code",
        code_challenge: challenge,
        code_challenge_method: "S256",
        company_id: companyId,
      })).split("/").at(-1)!;
      const consent = await oauth.consent(requestId, { type: "board", source: "session", userId }, {
        decision: "approve",
        companyId,
        allowWrites: true,
        allowConfiguration: true,
      });
      const tokens = await oauth.token({
        grant_type: "authorization_code",
        client_id: client.client_id,
        redirect_uri: redirectUri,
        resource: config.resource,
        code: new URL(consent.redirectUrl).searchParams.get("code")!,
        code_verifier: verifier,
      });
      return tokens.access_token;
    }
    adminToken = await personalGrant(adminId);
    secondAdminToken = await personalGrant(adminId);
    memberToken = await personalGrant(memberId);

    const api = express.Router();
    api.use(boardMutationGuard());
    api.use(agentRoutes(db));
    api.use(accessRoutes(db, {
      deploymentMode: "authenticated",
      deploymentExposure: "private",
      bindHost: "127.0.0.1",
      allowedHostnames: [],
      authPublicBaseUrl: config.origin,
    }));
    api.use(secretRoutes(db));
    api.use(environmentRoutes(db));
    api.use(instanceSettingsRoutes(db));
    execute = createPublicMcpExecutor(db, oauth, createMcpApiDispatch(api));
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (runLogDir) await rm(runLogDir, { recursive: true, force: true });
    vi.unstubAllEnvs();
  });

  const callAdmin = (name: string, args: Record<string, unknown> = {}): Promise<any> =>
    execute(adminToken, name, { companyId, ...args }) as Promise<any>;
  const callMember = (name: string, args: Record<string, unknown> = {}): Promise<any> =>
    execute(memberToken, name, { companyId, ...args }) as Promise<any>;

  async function seedPrimaryAgent(ownerUserId = adminId) {
    const agentId = randomUUID();
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: `Lifecycle Agent ${agentId.slice(0, 8)}`,
      status: "idle",
      createdByUserId: ownerUserId,
      adapterConfig: {},
      runtimeConfig: {},
    });
    await db.insert(userCompanyPreferences).values({
      companyId,
      userId: ownerUserId,
      primaryAgentId: agentId,
      primaryAgentInitialized: true,
    }).onConflictDoUpdate({
      target: [userCompanyPreferences.companyId, userCompanyPreferences.userId],
      set: { primaryAgentId: agentId, updatedAt: new Date() },
    });
    return agentId;
  }

  it("lists and reads agent runs, events and a log excerpt", async () => {
    const listed = await callAdmin("paperclip_list_runs", { agentId: runAgentId, limit: 10 });
    expect(Array.isArray(listed.runs)).toBe(true);
    expect((listed.runs as Array<Record<string, unknown>>).some((run) => run.id === runId)).toBe(true);

    const run = await callAdmin("paperclip_get_run", { runId });
    expect(run.run).toMatchObject({ id: runId, companyId, agentId: runAgentId, status: "succeeded" });

    const events = await callAdmin("paperclip_list_run_events", { runId, limit: 20 });
    expect(Array.isArray(events.events)).toBe(true);
    expect((events.events as Array<Record<string, unknown>>).some((event) => event.seq === 1 && event.message === "operator event line")).toBe(true);

    const log = await callAdmin("paperclip_read_run_log", { runId, limitBytes: 4096 });
    expect(log.log).toMatchObject({ runId });
    expect(String((log.log as Record<string, unknown>).content)).toContain("operator-log-line");
    expect(log.log).not.toHaveProperty("logRef");
  });

  it("controls an agent lifecycle and keeps the existing agent update tool enough for another person's agent", async () => {
    const agentId = await seedPrimaryAgent(adminId);
    const paused = await callAdmin("paperclip_pause_agent", { agentId, requestId: randomUUID() });
    expect(paused.agent).toMatchObject({ id: agentId, status: "paused" });
    expect((paused.agent as Record<string, unknown>).lifecycleHolds).toContain("manual");
    const resumed = await callAdmin("paperclip_resume_agent", { agentId, requestId: randomUUID() });
    expect(resumed.agent).toMatchObject({ id: agentId });
    expect((resumed.agent as Record<string, unknown>).lifecycleHolds).toEqual([]);
    const terminated = await callAdmin("paperclip_terminate_agent", { agentId, requestId: randomUUID() });
    expect(terminated.agent).toMatchObject({ id: agentId, status: "terminated" });

    const otherAgentId = randomUUID();
    await db.insert(agents).values({
      id: otherAgentId,
      companyId,
      name: "Other Person Agent",
      title: "Before",
      status: "idle",
      createdByUserId: otherAgentOwnerId,
      adapterConfig: {},
      runtimeConfig: {},
    });
    const updated = await callAdmin("paperclip_update_agent", {
      agentId: otherAgentId,
      requestId: randomUUID(),
      changes: { title: "After" },
    });
    expect(updated.agent).toMatchObject({ id: otherAgentId, title: "After" });
  });

  it("manages company invites and member roles through the route checks", async () => {
    const created = await callAdmin("paperclip_create_invite", {
      allowedJoinTypes: "both",
      humanRole: "operator",
      requestId: randomUUID(),
    });
    expect(created.invite).toMatchObject({ companyId, allowedJoinTypes: "both" });
    expect(typeof created.token).toBe("string");
    expect(created.invite).not.toHaveProperty("tokenHash");

    const listed = await callAdmin("paperclip_list_invites", { state: "active" });
    expect((listed.invites as Array<Record<string, unknown>>).some((invite) => invite.id === (created.invite as Record<string, unknown>).id)).toBe(true);
    expect(JSON.stringify(listed)).not.toContain(String(created.token));
    expect(JSON.stringify(listed)).not.toContain("tokenHash");

    const revoked = await callAdmin("paperclip_revoke_invite", {
      inviteId: (created.invite as Record<string, unknown>).id,
      requestId: randomUUID(),
    });
    expect(revoked.invite).toMatchObject({ id: (created.invite as Record<string, unknown>).id });
    expect((revoked.invite as Record<string, unknown>).revokedAt).toBeTruthy();
    expect(revoked.invite).not.toHaveProperty("tokenHash");

    const changed = await callAdmin("paperclip_update_member_role", {
      memberId: targetMemberId,
      membershipRole: "viewer",
      requestId: randomUUID(),
    });
    expect(changed.member).toMatchObject({ id: targetMemberId, membershipRole: "viewer" });
  });

  it("lists, creates and rotates company secrets without returning a value", async () => {
    const firstValue = `first-secret-sentinel-${randomUUID()}`;
    const secondValue = `second-secret-sentinel-${randomUUID()}`;
    const created = await callAdmin("paperclip_create_secret", {
      requestId: randomUUID(),
      secret: { name: "Operator secret", key: "operator_secret", value: firstValue },
    });
    const secretId = (created.secret as Record<string, unknown>).id;
    expect(created.secret).toMatchObject({ name: "Operator secret", key: "operator_secret" });
    expect(JSON.stringify(created)).not.toContain(firstValue);

    const listed = await callAdmin("paperclip_list_secrets");
    expect((listed.secrets as Array<Record<string, unknown>>).some((secret) => secret.id === secretId)).toBe(true);
    expect(JSON.stringify(listed)).not.toContain(firstValue);

    const rotated = await callAdmin("paperclip_rotate_secret", {
      secretId,
      requestId: randomUUID(),
      value: secondValue,
    });
    expect(rotated.secret).toMatchObject({ id: secretId });
    expect(JSON.stringify(rotated)).not.toContain(secondValue);

    const receipts = await db.select().from(mcpMutationReceipts).where(and(
      eq(mcpMutationReceipts.companyId, companyId),
      inArray(mcpMutationReceipts.operation, ["paperclip_create_secret", "paperclip_rotate_secret"]),
    ));
    expect(receipts.length).toBeGreaterThanOrEqual(2);
    const logs = await db.select().from(activityLog).where(eq(activityLog.companyId, companyId));
    const persisted = JSON.stringify({ receipts, logs });
    expect(persisted).not.toContain(firstValue);
    expect(persisted).not.toContain(secondValue);
  });

  it("lists, reads and updates environments and instance settings without echoing secret values", async () => {
    const listed = await callAdmin("paperclip_list_environments");
    expect((listed.environments as Array<Record<string, unknown>>).some((environment) => environment.id === environmentId)).toBe(true);
    expect(JSON.stringify(listed)).not.toContain("environment-value-sentinel");

    const read = await callAdmin("paperclip_get_environment", { environmentId });
    expect(read.environment).toMatchObject({ id: environmentId, name: "Operator Environment" });
    expect(JSON.stringify(read)).not.toContain("environment-value-sentinel");
    expect(read.environment).not.toHaveProperty("config");

    const updated = await callAdmin("paperclip_update_environment", {
      environmentId,
      requestId: randomUUID(),
      changes: { name: "Updated Environment" },
    });
    expect(updated.environment).toMatchObject({ id: environmentId, name: "Updated Environment" });

    const settings = await callAdmin("paperclip_get_instance_settings");
    expect(settings.settings).toHaveProperty("id");

    const patched = await callAdmin("paperclip_update_instance_settings", {
      requestId: randomUUID(),
      changes: { defaultEnvironmentId: environmentId },
    });
    expect(patched.settings).toMatchObject({ defaultEnvironmentId: environmentId });
  });

  it("lists every new operation in paperclip_search_api and keeps existing operations", async () => {
    for (const name of newOperationNames) {
      const found = await callAdmin("paperclip_search_api", { query: name });
      expect((found.operations as Array<Record<string, unknown>>).some((operation) => operation.operationId === name), name).toBe(true);
    }
    for (const name of ["paperclip_update_agent", "paperclip_create_task", "paperclip_list_agents", "paperclip_read_document"]) {
      const found = await callAdmin("paperclip_search_api", { query: name });
      expect((found.operations as Array<Record<string, unknown>>).some((operation) => operation.operationId === name), name).toBe(true);
    }
  });

  it("lets the route refuse a non-admin, refuses another company, and keeps requestId receipts", async () => {
    const agentId = await seedPrimaryAgent(adminId);
    const pauseDenied = await callMember("paperclip_pause_agent", { agentId, requestId: randomUUID() });
    expect(pauseDenied).toMatchObject({ outcome: "rejected", status: 403 });
    const [agentAfter] = await db.select().from(agents).where(eq(agents.id, agentId));
    expect(agentAfter?.status).toBe("idle");

    const roleDenied = await callMember("paperclip_update_member_role", {
      memberId: targetMemberId,
      membershipRole: "admin",
      requestId: randomUUID(),
    });
    expect(roleDenied).toMatchObject({ outcome: "rejected", status: 403 });
    const [memberAfter] = await db.select().from(companyMemberships).where(eq(companyMemberships.id, targetMemberId));
    expect(memberAfter?.membershipRole).toBe("viewer");

    const environmentDenied = await callMember("paperclip_update_environment", {
      environmentId,
      requestId: randomUUID(),
      changes: { name: "Non-admin change" },
    });
    expect(environmentDenied).toMatchObject({ outcome: "rejected", status: 403 });
    const [environmentAfter] = await db.select().from(environments).where(eq(environments.id, environmentId));
    expect(environmentAfter?.name).toBe("Updated Environment");

    const settingsDenied = await callMember("paperclip_update_instance_settings", {
      requestId: randomUUID(),
      changes: { defaultEnvironmentId: null },
    });
    expect(settingsDenied).toMatchObject({ outcome: "rejected", status: 403 });

    await expect(execute(adminToken, "paperclip_list_runs", { companyId: otherCompanyId }))
      .rejects.toThrow(new McpCapabilityError("Company does not match the authorized connection."));

    const requestId = randomUUID();
    const inviteArgs = { allowedJoinTypes: "agent", humanRole: null, requestId };
    const first = await callAdmin("paperclip_create_invite", inviteArgs);
    const replay = await callAdmin("paperclip_create_invite", inviteArgs);
    expect(replay.invite).toEqual(first.invite);
    await expect(callAdmin("paperclip_create_invite", { ...inviteArgs, allowedJoinTypes: "human" }))
      .rejects.toThrow("requestId was already used with different arguments.");
  });

  it("shows an invite's token once: neither the stored receipt nor a replay holds it or a link made from it", async () => {
    const args = { allowedJoinTypes: "human", humanRole: "operator", requestId: randomUUID() };
    const first = await callAdmin("paperclip_create_invite", args);
    const token = String(first.token);
    expect(token.length).toBeGreaterThan(10);
    expect(String(first.inviteUrl ?? first.invitePath)).toContain(token);

    const [receipt] = await db.select().from(mcpMutationReceipts).where(eq(mcpMutationReceipts.requestId, args.requestId));
    expect(receipt).toMatchObject({ status: "completed", operation: "paperclip_create_invite" });
    expect(JSON.stringify(receipt)).not.toContain(token);

    const replay = await callAdmin("paperclip_create_invite", args);
    expect(JSON.stringify(replay)).not.toContain(token);
    expect(replay).toMatchObject({ invite: { id: first.invite.id }, tokenAlreadyShown: true });
    expect(String(replay.message)).toMatch(/shown once/);
    // The replay made no second invite.
    const listed = await callAdmin("paperclip_list_invites", { state: "active", limit: 100 });
    expect((listed.invites as Array<Record<string, unknown>>).filter((invite) => invite.id === first.invite.id)).toHaveLength(1);
  });

  it("refuses to replay an operator receipt to the same person's other connection, and does not run the operation again", async () => {
    const args = { companyId, allowedJoinTypes: "agent", humanRole: null, requestId: randomUUID() };
    const first = await execute(adminToken, "paperclip_create_invite", args) as any;
    const before = await callAdmin("paperclip_list_invites", { limit: 100 });
    const other = await execute(secondAdminToken, "paperclip_create_invite", args).then((value) => ({ value }), (error: Error) => ({ error }));
    expect(other).toMatchObject({ error: { message: "requestId was already used by another connection." } });
    expect(JSON.stringify(other)).not.toContain(String(first.invite.id));
    expect((await callAdmin("paperclip_list_invites", { limit: 100 })).invites).toHaveLength((before.invites as unknown[]).length);
    // The other connection's own operations still work.
    expect((await execute(secondAdminToken, "paperclip_get_run", { companyId, runId }) as any).run).toMatchObject({ id: runId });
  });

  it("does not offer a run status filter that the runs route would ignore", async () => {
    const runningId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runningId, companyId, agentId: runAgentId, scopeKind: "company",
      invocationSource: "on_demand", status: "failed", startedAt: new Date(), finishedAt: new Date(), runtimeMode: "legacy" });
    const asked = await callAdmin("paperclip_list_runs", { agentId: runAgentId, status: "failed" })
      .then((value: any) => (value.runs as Array<Record<string, unknown>>).map((run) => run.status), () => "refused");
    // Either only failed runs, or a refusal: never other runs under a status the caller asked for.
    expect(asked === "refused" || (asked as unknown[]).every((status) => status === "failed"), JSON.stringify(asked)).toBe(true);
    const found = await callAdmin("paperclip_search_api", { query: "paperclip_list_runs" });
    expect(JSON.stringify(found.operations[0].inputSchema.properties)).not.toContain('"status"');
    expect(String(found.operations[0].description)).not.toMatch(/filtered by agent or status/);
  });

  it("a pause whose Stop is not confirmed says so and names the runs", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const agentId = await seedPrimaryAgent(adminId);
    const foreignRunId = randomUUID();
    // A live run another controller executes: this process gets no receipt that it ended.
    await db.insert(heartbeatRuns).values({ id: foreignRunId, companyId, agentId, scopeKind: "company", invocationSource: "on_demand",
      status: "running", startedAt: new Date(), runtimeMode: "legacy", controllerBootId: randomUUID(),
      controllerLeaseExpiresAt: new Date(Date.now() + 60_000), processPid: 4242, processStartedAt: new Date() });
    const args = { agentId, requestId: randomUUID() };
    const paused = await callAdmin("paperclip_pause_agent", args);
    expect(paused.agent).toMatchObject({ id: agentId, status: "paused" });
    expect(paused.stop).toMatchObject({ state: "pending", runIds: [foreignRunId], runs: [{ runId: foreignRunId, reason: "unconfirmed" }] });
    expect(String(paused.stop.reason)).toMatch(/not confirmed stopped/);
    expect(await callAdmin("paperclip_pause_agent", args)).toEqual(paused);
    // A pause with nothing left running names no pending Stop.
    const quiet = await callAdmin("paperclip_pause_agent", { agentId: await seedPrimaryAgent(adminId), requestId: randomUUID() });
    expect(quiet).not.toHaveProperty("stop");
  }, 90_000);

  it("offers and runs the operator operations only while the instance is operator-managed", async () => {
    const app = express();
    app.use(express.json());
    app.use(publicMcpIngressRoutes(oauth, execute));
    const toolNames = async () => {
      const answer = await request(app).post("/mcp/paperclip").set("Authorization", `Bearer ${adminToken}`)
        .set("Accept", "application/json, text/event-stream").send({ jsonrpc: "2.0", id: 1, method: "tools/list" });
      expect(answer.status).toBe(200);
      return (answer.body.result.tools as Array<{ name: string }>).map((tool) => tool.name);
    };
    expect(await toolNames()).toEqual(expect.arrayContaining(newOperationNames));

    await instanceSettingsService(db).updateGeneral({ operatorManaged: false });
    try {
      const offered = await toolNames();
      expect(offered.filter((name) => newOperationNames.includes(name))).toEqual([]);
      expect(offered).toEqual(expect.arrayContaining(["paperclip_update_agent", "paperclip_create_task"]));
      for (const name of newOperationNames) {
        const found = await callAdmin("paperclip_search_api", { query: name });
        expect((found.operations as Array<Record<string, unknown>>).some((operation) => operation.operationId === name), name).toBe(false);
        await expect(callAdmin(name, { requestId: randomUUID() }), name).rejects.toThrow(new McpCapabilityError("Unknown Paperclip operation."));
        await expect(callAdmin("paperclip_call_api", { operationId: name, arguments: { companyId } }), name)
          .rejects.toThrow(new McpCapabilityError("Unknown Paperclip operation."));
      }
    } finally {
      await instanceSettingsService(db).updateGeneral({ operatorManaged: true });
    }
    expect(await toolNames()).toEqual(expect.arrayContaining(newOperationNames));
  });
});
