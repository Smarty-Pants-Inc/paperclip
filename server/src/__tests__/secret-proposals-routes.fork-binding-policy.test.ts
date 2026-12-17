// test-budget:allow-standalone-db: the agent secret binding policy is fork-only; its cases stay out of the upstream secret-proposals-routes file.
import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agentConfigRevisions,
  agentTaskSessions,
  agents,
  companies,
  companySecretBindingApprovalRequirements,
  companySecretBindings,
  companySecretProposals,
  companySecretVersions,
  companySecrets,
  createDb,
  heartbeatRuns,
  issueComments,
  issueThreadInteractions,
  issues,
  userCompanyPreferences,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { secretRoutes } from "../routes/secrets.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { createSecretProposalsService } from "../services/secret-proposals.js";
import { secretService } from "../services/secrets.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const externalTestDatabase = resolveExternalTestDatabaseUrl("PAPERCLIP_SECRET_PROPOSAL_TEST_DATABASE_URL");
const embeddedPostgresSupport = externalTestDatabase ? { supported: true } : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("agent secret binding policy", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  const previousKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const secretsTmpDir = path.join(os.tmpdir(), `paperclip-binding-policy-${randomUUID()}`);

  beforeAll(async () => {
    mkdirSync(secretsTmpDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(secretsTmpDir, "master.key");
    if (externalTestDatabase) {
      db = createDb(externalTestDatabase, { maxConnections: 6, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
      return;
    }
    const started = await startEmbeddedPostgresTestDatabase("secret-binding-policy");
    stopDb = started.cleanup;
    db = createDb(started.connectionString, { maxConnections: 6, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
  });

  afterEach(async () => {
    await db.delete(activityLog);
    await db.delete(issueComments);
    await db.delete(companySecretProposals);
    await db.delete(issueThreadInteractions);
    await db.delete(companySecretBindingApprovalRequirements);
    await db.delete(companySecretBindings);
    await db.delete(companySecretVersions);
    await db.delete(companySecrets);
    await db.delete(issues);
    await db.delete(agentTaskSessions);
    await db.delete(userCompanyPreferences);
    await db.delete(heartbeatRuns);
    await db.delete(agentConfigRevisions);
    await db.delete(agents);
    await db.delete(companies);
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await stopDb?.();
    if (previousKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previousKeyFile;
    rmSync(secretsTmpDir, { recursive: true, force: true });
  });

  /**
   * A lead with a running run on a checked-out task (so a waiting proposal
   * makes a card there), one report and one peer. The company row is written
   * without the policy column, as on a server that ran the migration. The lead
   * already holds \`deploy/token\` (an \`access.*\` binding of its own) and does
   * not hold \`vendor/key\`.
   */
  async function seed(options: { leadPermissions?: Record<string, unknown> } = {}) {
    const companyId = randomUUID();
    const leadId = randomUUID();
    const reportId = randomUUID();
    const peerId = randomUUID();
    const runId = randomUUID();
    const issueId = randomUUID();
    await db.execute(sql`
      INSERT INTO companies (id, name, issue_prefix, status)
      VALUES (${companyId}, 'Binding policy', ${`B${companyId.slice(0, 7)}`.toUpperCase()}, 'active')
    `);
    const agent = (id: string, name: string, reportsTo: string | null, permissions: Record<string, unknown> = {}) => ({
      id, companyId, name, role: "engineer", adapterType: "codex_local", adapterConfig: {}, permissions, status: "idle", reportsTo,
    });
    await db.insert(agents).values(agent(leadId, "Lead", null, options.leadPermissions));
    await db.insert(agents).values([agent(reportId, "Writer", leadId), agent(peerId, "Peer", null)]);
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId: leadId, status: "running", responsibleUserId: "user-1", contextSnapshot: { issueId },
    });
    await db.insert(issues).values({
      id: issueId, companyId, title: "Needs a key", identifier: `BP-${companyId.slice(0, 4)}`, status: "in_progress",
      responsibleUserId: "user-1", executionRunId: runId,
    });
    const secret = await secretService(db).create(companyId, {
      name: "deploy/token", key: "DEPLOY_TOKEN", provider: "local_encrypted", value: "binding-policy-test-value",
    });
    // The lead's own binding, as an approved binding leaves it: in its configuration and as a binding row.
    await db.update(agents).set({
      adapterConfig: { "access.deploy_token": { type: "secret_ref", secretId: secret.id, version: "latest" } },
    }).where(eq(agents.id, leadId));
    await secretService(db).createBinding({
      companyId, secretId: secret.id, targetType: "agent", targetId: leadId, configPath: "access.deploy_token",
    });
    const notHeld = await secretService(db).create(companyId, {
      name: "vendor/key", key: "VENDOR_KEY", provider: "local_encrypted", value: "binding-policy-not-held-value",
    });
    return { companyId, leadId, reportId, peerId, runId, issueId, secretId: secret.id, notHeldSecretId: notHeld.id };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  function agentApp(fixture: Fixture, agentId = fixture.leadId, runId = fixture.runId) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", agentId, companyId: fixture.companyId, runId, source: "agent_jwt", keyScope: { kind: "standard" } };
      next();
    });
    app.use("/api", secretRoutes(db));
    app.use(errorHandler);
    return app;
  }

  function boardApp(fixture: Fixture, role: "admin" | "member") {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "board",
        userId: `${role}-user`,
        companyIds: [fixture.companyId],
        source: "session",
        memberships: [{ companyId: fixture.companyId, status: "active", membershipRole: role }],
      };
      next();
    });
    app.use("/api", secretRoutes(db));
    app.use(errorHandler);
    return app;
  }

  const propose = (fixture: Fixture, body: Record<string, unknown>) => request(agentApp(fixture))
    .post("/api/agents/me/secret-proposals")
    .send({ kind: "binding", justification: "The writer needs the deploy token", ...body });

  const cards = (fixture: Fixture) => db.select().from(issueThreadInteractions)
    .where(eq(issueThreadInteractions.issueId, fixture.issueId));
  const actions = async (fixture: Fixture) => (await db.select().from(activityLog)
    .where(eq(activityLog.companyId, fixture.companyId))).map((row) => row.action);
  // The proposer names its own binding: the only source the policy applies at once.
  const OWN_SOURCE = "access.deploy_token";
  const proposeOwn = (fixture: Fixture, body: Record<string, unknown> = {}) =>
    propose(fixture, { sourceConfigPath: OWN_SOURCE, targetAgentId: fixture.reportId, configPath: "env.DEPLOY_TOKEN", ...body });
  /** A saved session of the agent on a task; it counts as kept until that task is done or cancelled. */
  async function keepConversation(fixture: Fixture, agentId: string) {
    const taskId = randomUUID();
    await db.insert(issues).values({
      id: taskId, companyId: fixture.companyId, title: "Open conversation", identifier: `BK-${taskId.slice(0, 6)}`,
      status: "in_progress", responsibleUserId: "user-1",
    });
    await db.insert(agentTaskSessions).values({
      companyId: fixture.companyId, agentId, adapterType: "codex_local", taskKey: taskId,
      sessionParamsJson: { sessionId: `kept-${taskId.slice(0, 6)}` },
    });
    return taskId;
  }
  /** Pins the lead's own binding of the deploy token to a version, in its configuration and binding row. */
  async function pinOwnBinding(fixture: Fixture, version: number) {
    await db.update(agents).set({
      adapterConfig: { [OWN_SOURCE]: { type: "secret_ref", secretId: fixture.secretId, version } },
    }).where(eq(agents.id, fixture.leadId));
    await db.update(companySecretBindings).set({ versionSelector: String(version) }).where(and(
      eq(companySecretBindings.targetId, fixture.leadId),
      eq(companySecretBindings.configPath, OWN_SOURCE),
    ));
  }
  const agentEnv = async (agentId: string) => {
    const [row] = await db.select({ adapterConfig: agents.adapterConfig }).from(agents).where(eq(agents.id, agentId));
    return (row?.adapterConfig as { env?: Record<string, unknown> }).env ?? {};
  };

  it("applies at once a binding the proposer names by its own sourceConfigPath, onto a report, with no card", async () => {
    const fixture = await seed();
    const [own] = await db.select({ id: companySecretBindings.id }).from(companySecretBindings)
      .where(and(eq(companySecretBindings.targetId, fixture.leadId), eq(companySecretBindings.configPath, OWN_SOURCE)));
    const response = await proposeOwn(fixture);

    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({
      status: "approved",
      resolvedByPolicy: "automatic",
      resolvedByUserId: null,
      secretId: fixture.secretId,
      appliedBindingConfigPath: "env.DEPLOY_TOKEN",
      interactionId: null,
      waitsFor: null,
      originIssue: { id: fixture.issueId },
    });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: "latest" }),
    });
    expect(await cards(fixture)).toEqual([]);

    const activity = await db.select().from(activityLog).where(eq(activityLog.companyId, fixture.companyId));
    expect(activity.find((row) => row.action === "secret.proposal.approved")).toMatchObject({
      actorType: "system",
      actorId: "agent_secret_binding_policy",
      entityId: response.body.id,
      details: expect.objectContaining({
        approvedBy: "policy", policy: "agent_secret_binding_policy", mode: "automatic",
        proposerAgentId: fixture.leadId, targetAgentId: fixture.reportId, secretId: fixture.secretId,
        sourceBindingId: own!.id,
      }),
    });
    expect(activity.find((row) => row.action === "agent.updated")).toMatchObject({
      actorType: "agent", actorId: fixture.leadId, runId: fixture.runId, entityId: fixture.reportId,
      details: expect.objectContaining({ adapterConfig: true, approvedByPolicy: "automatic", configPath: "env.DEPLOY_TOKEN" }),
    });
    expect(activity.find((row) => row.action === "secret.binding.created" && row.entityId === fixture.reportId)).toMatchObject({
      actorType: "agent", actorId: fixture.leadId, entityId: fixture.reportId,
    });
    expect(activity.map((row) => row.action)).not.toContain("issue.thread_interaction_created");
    expect(await db.select().from(agentConfigRevisions).where(eq(agentConfigRevisions.agentId, fixture.reportId)))
      .toEqual([expect.objectContaining({ createdByAgentId: fixture.leadId, createdByUserId: null })]);
  });

  it("holds a binding onto the proposer itself while its own run is unfinished, and applies it once that run ends", async () => {
    const fixture = await seed();
    const response = await proposeOwn(fixture, { targetAgentId: undefined, configPath: "env.DEPLOY_TOKEN" });
    expect(response.status).toBe(201);
    // The proposing run is the proposer's own live turn: applying now could start it over.
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: "target_conversations" });
    expect(await agentEnv(fixture.leadId)).toEqual({});

    const service = createSecretProposalsService(db);
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ waiting: 1, applied: 0 });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, fixture.runId));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1 });

    // Its next run sees the key.
    const nextRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: nextRunId, companyId: fixture.companyId, agentId: fixture.leadId, status: "running" });
    const listed = await request(agentApp(fixture, fixture.leadId, nextRunId)).get("/api/agents/me/secrets");
    expect(listed.status).toBe(200);
    expect(listed.body.secrets).toEqual(expect.arrayContaining([expect.objectContaining({ secretRef: fixture.secretId })]));
    expect(await agentEnv(fixture.leadId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: "latest" }),
    });
    expect(await db.select({ configPath: companySecretBindings.configPath }).from(companySecretBindings).where(and(
      eq(companySecretBindings.targetId, fixture.leadId),
      eq(companySecretBindings.secretId, fixture.secretId),
    ))).toEqual(expect.arrayContaining([{ configPath: OWN_SOURCE }, { configPath: "env.DEPLOY_TOKEN" }]));
    expect(await cards(fixture)).toEqual([]);
  });

  it("passes on exactly the version the proposer's own binding selects, never the latest", async () => {
    const fixture = await seed();
    await pinOwnBinding(fixture, 1);
    const response = await proposeOwn(fixture);
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "approved", resolvedByPolicy: "automatic" });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: 1 }),
    });
    expect(await db.select({ versionSelector: companySecretBindings.versionSelector }).from(companySecretBindings).where(and(
      eq(companySecretBindings.targetId, fixture.reportId),
      eq(companySecretBindings.secretId, fixture.secretId),
    ))).toEqual([{ versionSelector: "1" }]);
    const approved = (await db.select().from(activityLog).where(eq(activityLog.companyId, fixture.companyId)))
      .find((row) => row.action === "secret.proposal.approved");
    expect(approved?.details).toMatchObject({ versionSelector: 1 });
  });

  it("keeps the pinned version when a waiting binding applies later, and gives a person the card when the proposer's versions differ", async () => {
    const fixture = await seed();
    await pinOwnBinding(fixture, 1);
    const firstTask = await keepConversation(fixture, fixture.reportId);
    const pinned = await proposeOwn(fixture);
    expect(pinned.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    const service = createSecretProposalsService(db);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, firstTask));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1 });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: 1 }),
    });

    // The proposer now also holds the same secret at "latest" under another path:
    // no single version it is entitled to pass on, so a person decides.
    await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture, { configPath: "env.DEPLOY_TOKEN_2" });
    expect(waiting.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    await secretService(db).createBinding({
      companyId: fixture.companyId, secretId: fixture.secretId, targetType: "agent", targetId: fixture.leadId,
      configPath: "access.deploy_token_latest",
    });
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1, applied: 0 });
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id));
    expect(row).toMatchObject({ status: "pending", waitsFor: null });
    expect(await cards(fixture)).toEqual([expect.objectContaining({ title: "Confirm secret binding" })]);
    expect(Object.keys(await agentEnv(fixture.reportId))).toEqual(["DEPLOY_TOKEN"]);
  });

  it("waits for a target's unfinished run or a session that is not saved yet, as a first live turn leaves it", async () => {
    const fixture = await seed();
    const service = createSecretProposalsService(db);
    const targetRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: targetRunId, companyId: fixture.companyId, agentId: fixture.reportId, status: "running" });
    const duringRun = await proposeOwn(fixture);
    expect(duringRun.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    expect(duringRun.body.waitingNote).toContain("Pending until Writer's open conversations and unfinished runs end");

    // The run ends with only a stub session on an open task (not saved yet): still held.
    const taskId = randomUUID();
    await db.insert(issues).values({
      id: taskId, companyId: fixture.companyId, title: "First turn", identifier: `BF-${taskId.slice(0, 6)}`,
      status: "in_progress", responsibleUserId: "user-1",
    });
    await db.insert(agentTaskSessions).values({
      companyId: fixture.companyId, agentId: fixture.reportId, adapterType: "codex_local", taskKey: taskId,
    });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, targetRunId));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ waiting: 1, applied: 0 });
    expect(await agentEnv(fixture.reportId)).toEqual({});

    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1 });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
  });

  it("keeps the person's card for a company secret the proposer does not hold, for a report or for itself", async () => {
    const fixture = await seed();
    const forReport = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.reportId, configPath: "env.VENDOR_KEY",
    });
    expect(forReport.status).toBe(201);
    expect(forReport.body).toMatchObject({ status: "pending", resolvedByPolicy: null, appliedBindingConfigPath: null, waitsFor: null });
    const forItself = await propose(fixture, { secretId: fixture.notHeldSecretId, configPath: "env.VENDOR_KEY" });
    expect(forItself.status).toBe(201);
    expect(forItself.body).toMatchObject({ status: "pending", resolvedByPolicy: null });
    expect(await cards(fixture)).toEqual([
      expect.objectContaining({ title: "Confirm secret binding", effectiveResolverPolicy: "human_only" }),
      expect.objectContaining({ title: "Confirm secret binding", effectiveResolverPolicy: "human_only" }),
    ]);
    expect(await agentEnv(fixture.reportId)).toEqual({});
    expect(await agentEnv(fixture.leadId)).toEqual({});
    expect(await actions(fixture)).not.toContain("secret.proposal.approved");
  });

  it("keeps the person's card for a held secret named by its id rather than the proposer's own binding", async () => {
    const fixture = await seed();
    const response = await propose(fixture, {
      secretId: fixture.secretId, targetAgentId: fixture.reportId, configPath: "env.DEPLOY_TOKEN",
    });
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("holds a binding onto a target with a kept conversation, with no card, and applies it once that conversation ends", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const response = await proposeOwn(fixture);

    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: "target_conversations" });
    expect(response.body.waitingNote).toContain("Pending until Writer's open conversations and unfinished runs end");
    expect(response.body.waitingNote).toContain("1Password");
    expect(response.body.waitingNote).toContain("it expires like any pending request instead of applying");
    expect(await cards(fixture)).toEqual([]);
    expect(await agentEnv(fixture.reportId)).toEqual({});
    expect(await actions(fixture)).toContain("secret.proposal.waiting");

    // The target reads the waiting binding on its own list.
    const targetRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: targetRunId, companyId: fixture.companyId, agentId: fixture.reportId, status: "running" });
    const incoming = await request(agentApp(fixture, fixture.reportId, targetRunId)).get("/api/agents/me/secret-proposals");
    expect(incoming.status).toBe(200);
    expect(incoming.body.proposals).toEqual([expect.objectContaining({ id: response.body.id, waitsFor: "target_conversations" })]);

    const service = createSecretProposalsService(db);
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ waiting: 1, applied: 0 });
    expect(await agentEnv(fixture.reportId)).toEqual({});

    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    // Its own run that read the list is unfinished: still held until it ends.
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ waiting: 1, applied: 0 });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, targetRunId));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1 });
    const [settled] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, response.body.id));
    expect(settled).toMatchObject({ status: "approved", resolvedByPolicy: "automatic", appliedBindingConfigPath: "env.DEPLOY_TOKEN" });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
    expect(await cards(fixture)).toEqual([]);
  });

  it("keeps a binding pending, without errors or a card, while its target always holds a conversation", async () => {
    const fixture = await seed();
    await keepConversation(fixture, fixture.reportId);
    const response = await proposeOwn(fixture);
    expect(response.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });

    const service = createSecretProposalsService(db);
    for (let check = 0; check < 3; check += 1) {
      expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ waiting: 1, applied: 0, card: 0, rejected: 0 });
    }
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, response.body.id));
    expect(row).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    expect(await cards(fixture)).toEqual([]);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("checks a waiting binding at once after a run of its target ends, and otherwise ten minutes later", async () => {
    const fixture = await seed();
    await keepConversation(fixture, fixture.reportId);
    const response = await proposeOwn(fixture);
    const service = createSecretProposalsService(db);
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, response.body.id));
    const [beforeRun] = await service.expiryDeadlines(fixture.companyId);
    expect(beforeRun?.dueAt).toBe(row!.updatedAt.getTime() + 10 * 60 * 1000);

    await db.insert(heartbeatRuns).values({
      companyId: fixture.companyId, agentId: fixture.reportId, status: "succeeded",
      finishedAt: new Date(row!.updatedAt.getTime() + 1000),
    });
    const [afterRun] = await service.expiryDeadlines(fixture.companyId);
    expect(afterRun?.dueAt).toBe(row!.updatedAt.getTime());
  });

  it("gives a waiting binding a person's card when the policy turns to approval meanwhile", async () => {
    const fixture = await seed();
    await keepConversation(fixture, fixture.reportId);
    const response = await proposeOwn(fixture);
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, fixture.companyId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1 });
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, response.body.id));
    expect(row).toMatchObject({ status: "pending", waitsFor: null });
    expect(await cards(fixture)).toEqual([expect.objectContaining({ title: "Confirm secret binding" })]);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("keeps the person's card when the target is a person's own main agent", async () => {
    const fixture = await seed();
    await db.insert(userCompanyPreferences).values({
      companyId: fixture.companyId, userId: "user-1", primaryAgentId: fixture.reportId, primaryAgentInitialized: true,
    });
    const response = await proposeOwn(fixture);
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("refuses an agent outside the proposer's reports and saves nothing", async () => {
    const fixture = await seed();
    const response = await proposeOwn(fixture, { targetAgentId: fixture.peerId });
    expect(response.status).toBe(403);
    expect(await db.select().from(companySecretProposals)).toEqual([]);
    expect(await agentEnv(fixture.peerId)).toEqual({});
  });

  it("keeps the person's card when the company's policy is approval", async () => {
    const fixture = await seed();
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, fixture.companyId));
    const response = await proposeOwn(fixture);
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, appliedBindingConfigPath: null });
    expect(await cards(fixture)).toEqual([expect.objectContaining({
      kind: "request_confirmation", title: "Confirm secret binding", effectiveResolverPolicy: "human_only",
    })]);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("keeps the person's card for a secret an admin marked as holding another party's data", async () => {
    const fixture = await seed();
    const marked = await request(boardApp(fixture, "admin"))
      .put(`/api/companies/${fixture.companyId}/agent-secret-binding-policy`)
      .send({ personApprovalSecretIds: [fixture.secretId] });
    expect(marked.status).toBe(200);

    const response = await proposeOwn(fixture);
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("leaves a new value waiting for a person, and its binding with a card", async () => {
    const fixture = await seed();
    const secret = await request(agentApp(fixture)).post("/api/agents/me/secret-proposals").send({
      kind: "secret", name: "vendor/token", value: "a-new-value-from-the-agent", justification: "Supplied for the task",
    });
    expect(secret.status).toBe(201);
    expect(secret.body).toMatchObject({ kind: "secret", status: "pending", resolvedByPolicy: null });

    const binding = await propose(fixture, { secretProposalId: secret.body.id, configPath: "env.VENDOR_TOKEN" });
    expect(binding.status).toBe(201);
    expect(binding.body).toMatchObject({ status: "pending", resolvedByPolicy: null });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await db.select().from(companySecrets).where(eq(companySecrets.name, "vendor/token"))).toEqual([]);
  });

  it("refuses a low-trust proposer", async () => {
    const fixture = await seed({
      leadPermissions: {
        trustPreset: "low_trust_review",
        authorizationPolicy: { trustBoundary: { mode: "low_trust_review", rootIssueId: randomUUID() } },
      },
    });
    const response = await proposeOwn(fixture);
    expect(response.status).toBe(403);
    expect(await db.select().from(companySecretProposals)).toEqual([]);
  });

  it("rolls the whole request back, unannounced, when the path already holds another value", async () => {
    const fixture = await seed();
    await db.update(agents).set({ adapterConfig: { env: { DEPLOY_TOKEN: { type: "plain", value: "already-set" } } } })
      .where(eq(agents.id, fixture.reportId));
    const before = await actions(fixture);
    const announced: string[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(fixture.companyId, (event) => {
      const action = (event.payload as { action?: unknown } | undefined)?.action;
      if (typeof action === "string") announced.push(action);
    });
    try {
      const response = await proposeOwn(fixture);
      expect(response.status).toBe(409);
    } finally {
      unsubscribe();
    }
    expect(await db.select().from(companySecretProposals)).toEqual([]);
    expect(await cards(fixture)).toEqual([]);
    expect(await actions(fixture)).toEqual(before);
    expect(announced).toEqual([]);
    expect(await agentEnv(fixture.reportId)).toEqual({ DEPLOY_TOKEN: { type: "plain", value: "already-set" } });
  });

  it("lets only a company admin read or change the policy", async () => {
    const fixture = await seed();
    const route = `/api/companies/${fixture.companyId}/agent-secret-binding-policy`;

    expect((await request(agentApp(fixture)).get(route)).status).toBe(403);
    expect((await request(agentApp(fixture)).put(route).send({ mode: "approval" })).status).toBe(403);
    expect((await request(boardApp(fixture, "member")).get(route)).status).toBe(403);
    expect((await request(boardApp(fixture, "member")).put(route).send({ mode: "approval" })).status).toBe(403);

    const admin = boardApp(fixture, "admin");
    expect((await request(admin).get(route)).body).toEqual({
      companyId: fixture.companyId, mode: "automatic", personApprovalSecrets: [],
    });
    const changed = await request(admin).put(route).send({ mode: "approval", personApprovalSecretIds: [fixture.secretId] });
    expect(changed.status).toBe(200);
    expect(changed.body).toEqual({
      companyId: fixture.companyId,
      mode: "approval",
      personApprovalSecrets: [{ id: fixture.secretId, name: "deploy/token", key: "deploy_token" }],
    });
    expect((await request(admin).get(route)).body).toEqual(changed.body);
    const [logged] = await db.select().from(activityLog).where(and(
      eq(activityLog.companyId, fixture.companyId),
      eq(activityLog.action, "company.agent_secret_binding_policy_updated"),
    ));
    expect(logged).toMatchObject({
      actorType: "user",
      actorId: "admin-user",
      details: expect.objectContaining({
        previousMode: "automatic", mode: "approval", personApprovalSecretIds: [fixture.secretId],
      }),
    });

    const unknown = await request(admin).put(route).send({ personApprovalSecretIds: [randomUUID()] });
    expect(unknown.status).toBe(422);
    await secretService(db).remove(fixture.secretId);
    expect((await request(admin).get(route)).body.personApprovalSecrets).toEqual([]);
    expect((await request(admin).put(route).send({ personApprovalSecretIds: [fixture.secretId] })).status).toBe(422);
  });
});
