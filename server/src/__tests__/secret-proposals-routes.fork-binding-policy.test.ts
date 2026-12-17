// test-budget:allow-standalone-db: the agent secret binding policy is fork-only; its cases stay out of the upstream secret-proposals-routes file.
import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agentConfigRevisions,
  agentTaskSessions,
  agents,
  companies,
  companyMemberships,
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
import { activityRoutes } from "../routes/activity.js";
import { secretRoutes } from "../routes/secrets.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../services/heartbeat/run-lifecycle.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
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

  beforeAll(async () => {
    await seedBystander();
  });

  /**
   * Every company a case creates. Cleanup removes only their rows, so a
   * shared test database keeps every row this suite did not create.
   */
  const createdCompanyIds = new Set<string>();
  async function removeCompanies(ids: string[]) {
    if (ids.length === 0) return;
    const secretIds = db.select({ id: companySecrets.id }).from(companySecrets).where(inArray(companySecrets.companyId, ids));
    await db.delete(activityLog).where(inArray(activityLog.companyId, ids));
    await db.delete(issueComments).where(inArray(issueComments.companyId, ids));
    await db.delete(companySecretProposals).where(inArray(companySecretProposals.companyId, ids));
    await db.delete(issueThreadInteractions).where(inArray(issueThreadInteractions.companyId, ids));
    await db.delete(companySecretBindingApprovalRequirements).where(inArray(companySecretBindingApprovalRequirements.companyId, ids));
    await db.delete(companySecretBindings).where(inArray(companySecretBindings.companyId, ids));
    await db.delete(companySecretVersions).where(inArray(companySecretVersions.secretId, secretIds));
    await db.delete(companySecrets).where(inArray(companySecrets.companyId, ids));
    await db.delete(issues).where(inArray(issues.companyId, ids));
    await db.delete(agentTaskSessions).where(inArray(agentTaskSessions.companyId, ids));
    await db.delete(userCompanyPreferences).where(inArray(userCompanyPreferences.companyId, ids));
    await db.delete(companyMemberships).where(inArray(companyMemberships.companyId, ids));
    await db.delete(heartbeatRuns).where(inArray(heartbeatRuns.companyId, ids));
    await db.delete(agentConfigRevisions).where(inArray(agentConfigRevisions.companyId, ids));
    await db.delete(agents).where(inArray(agents.companyId, ids));
    await db.delete(companies).where(inArray(companies.id, ids));
  }

  /**
   * Rows of a company this suite does not create, as another suite sharing an
   * external test database would leave them. The last case checks that they
   * are all still there.
   */
  const bystander = { companyId: randomUUID(), agentId: randomUUID(), runId: randomUUID(), issueId: randomUUID() };
  async function seedBystander() {
    await db.execute(sql`
      INSERT INTO companies (id, name, issue_prefix, status)
      VALUES (${bystander.companyId}, 'Bystander', ${`Y${bystander.companyId.slice(0, 7)}`.toUpperCase()}, 'active')
    `);
    await db.insert(agents).values({
      id: bystander.agentId, companyId: bystander.companyId, name: "Bystander", role: "engineer",
      adapterType: "codex_local", adapterConfig: {}, permissions: {}, status: "idle",
    });
    await db.insert(heartbeatRuns).values({ id: bystander.runId, companyId: bystander.companyId, agentId: bystander.agentId, status: "succeeded" });
    await db.insert(issues).values({
      id: bystander.issueId, companyId: bystander.companyId, title: "Bystander task",
      identifier: `BY-${bystander.issueId.slice(0, 4)}`, status: "in_progress",
    });
    await db.insert(issueComments).values({ companyId: bystander.companyId, issueId: bystander.issueId, body: "Not this suite's" });
    await db.insert(agentTaskSessions).values({
      companyId: bystander.companyId, agentId: bystander.agentId, adapterType: "codex_local", taskKey: bystander.issueId,
    });
    await db.insert(activityLog).values({
      companyId: bystander.companyId, actorType: "system", actorId: "bystander", action: "bystander.kept",
      entityType: "company", entityId: bystander.companyId,
    });
  }

  afterEach(async () => {
    const ids = [...createdCompanyIds];
    createdCompanyIds.clear();
    await removeCompanies(ids);
  });

  afterAll(async () => {
    if (db) await removeCompanies([bystander.companyId]);
    await db?.$client.end({ timeout: 1 });
    await stopDb?.();
    if (previousKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = previousKeyFile;
    rmSync(secretsTmpDir, { recursive: true, force: true });
  });

  /**
   * A lead with a running run on a checked-out task (so a waiting proposal
   * makes a card there), one report and one peer. The company is `automatic`,
   * as every company that existed when the migration ran and every company
   * Paperclip creates. The lead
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
    createdCompanyIds.add(companyId);
    await db.execute(sql`
      INSERT INTO companies (id, name, issue_prefix, status, agent_secret_binding_policy)
      VALUES (${companyId}, 'Binding policy', ${`B${companyId.slice(0, 7)}`.toUpperCase()}, 'active', 'automatic')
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
  /** The server's own run status writer, which a run's end goes through. */
  function runStatusWriter() {
    const deps = {
      ...createHeartbeatRunState(db), ...createHeartbeatRunPreparation(db),
      issuesSvc: { addComment: vi.fn(), listReviewAttention: vi.fn() },
      recovery: { escalateStrandedAssignedIssue: vi.fn() },
      companySkills: { completeTestRunForIssue: vi.fn() },
      budgets: { getInvocationBlock: vi.fn(async () => null) },
      treeControlSvc: { getActivePauseHoldGate: vi.fn(async () => null) },
      enqueueWakeup: vi.fn(),
      getCurrentUserRedactionOptions: vi.fn<HeartbeatLifecycleDependencies["getCurrentUserRedactionOptions"]>(async () => ({ enabled: false })),
      getAgentInvokability: vi.fn<HeartbeatLifecycleDependencies["getAgentInvokability"]>(async () => ({ invokable: true })),
      emitTerminalAgentTaskRun: vi.fn(), budgetHooks: {},
    } satisfies HeartbeatLifecycleDependencies;
    return createHeartbeatLifecycle(db, deps);
  }
  /**
   * A binding request already waiting for its target, written as a row: the
   * lead's request onto `targetId` for its own deploy token.
   */
  async function insertWaiting(fixture: Fixture, input: {
    targetId: string; configPath: string; secretId?: string; createdAt?: Date; updatedAt?: Date;
  }) {
    const [row] = await db.insert(companySecretProposals).values({
      companyId: fixture.companyId, kind: "binding", justification: "Waiting for the target",
      secretId: input.secretId ?? fixture.secretId, targetType: "agent", targetId: input.targetId,
      configPath: input.configPath, bindingTargetPolicySnapshot: "self_and_reports",
      proposerAncestorIdsSnapshot: [], targetAncestorIdsSnapshot: [fixture.leadId],
      proposedByAgentId: fixture.leadId, originIssueId: fixture.issueId, originRunId: fixture.runId,
      waitsFor: "target_conversations", expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000),
      ...(input.createdAt ? { createdAt: input.createdAt } : {}),
      ...(input.updatedAt ? { updatedAt: input.updatedAt } : {}),
    }).returning();
    return row!;
  }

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

  it("keeps the pinned version when a waiting binding applies later, and passes on the latest when the proposer's versions differ", async () => {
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
    // no single version it uses, so the target gets the latest, with no card.
    await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture, { configPath: "env.DEPLOY_TOKEN_2" });
    expect(waiting.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    await secretService(db).createBinding({
      companyId: fixture.companyId, secretId: fixture.secretId, targetType: "agent", targetId: fixture.leadId,
      configPath: "access.deploy_token_latest",
    });
    await db.update(issues).set({ status: "done" }).where(and(eq(issues.companyId, fixture.companyId), eq(issues.title, "Open conversation")));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1, card: 0 });
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id));
    expect(row).toMatchObject({ status: "approved", resolvedByPolicy: "automatic", waitsFor: null });
    expect(await cards(fixture)).toEqual([]);
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: 1 }),
      DEPLOY_TOKEN_2: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: "latest" }),
    });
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

  it("applies a company secret the proposer does not hold, named by its id, at the latest version and with no card, for a report or for itself", async () => {
    const fixture = await seed();
    const forReport = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.reportId, configPath: "env.VENDOR_KEY",
    });
    expect(forReport.status).toBe(201);
    expect(forReport.body).toMatchObject({
      status: "approved", resolvedByPolicy: "automatic", appliedBindingConfigPath: "env.VENDOR_KEY", interactionId: null, waitsFor: null,
    });
    expect(await agentEnv(fixture.reportId)).toEqual({
      VENDOR_KEY: expect.objectContaining({ type: "secret_ref", secretId: fixture.notHeldSecretId, version: "latest" }),
    });
    const approved = (await db.select().from(activityLog).where(eq(activityLog.companyId, fixture.companyId)))
      .find((row) => row.action === "secret.proposal.approved");
    expect(approved?.details).toMatchObject({ sourceBindingId: null, versionSelector: "latest" });

    // Onto itself it waits for its own unfinished run, then applies by itself.
    const forItself = await propose(fixture, { secretId: fixture.notHeldSecretId, configPath: "env.VENDOR_KEY" });
    expect(forItself.status).toBe(201);
    expect(forItself.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: "target_conversations" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, fixture.runId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1, card: 0 });
    expect(await agentEnv(fixture.leadId)).toEqual({
      VENDOR_KEY: expect.objectContaining({ type: "secret_ref", secretId: fixture.notHeldSecretId, version: "latest" }),
    });
    expect(await cards(fixture)).toEqual([]);
  });

  it("applies a held secret named by its id at the version the proposer itself uses", async () => {
    const fixture = await seed();
    await pinOwnBinding(fixture, 1);
    const [own] = await db.select({ id: companySecretBindings.id }).from(companySecretBindings)
      .where(and(eq(companySecretBindings.targetId, fixture.leadId), eq(companySecretBindings.configPath, OWN_SOURCE)));
    const response = await propose(fixture, {
      secretId: fixture.secretId, targetAgentId: fixture.reportId, configPath: "env.DEPLOY_TOKEN",
    });
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "approved", resolvedByPolicy: "automatic", interactionId: null });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: 1 }),
    });
    const approved = (await db.select().from(activityLog).where(eq(activityLog.companyId, fixture.companyId)))
      .find((row) => row.action === "secret.proposal.approved");
    expect(approved?.details).toMatchObject({ sourceBindingId: own!.id, versionSelector: 1 });
    expect(await cards(fixture)).toEqual([]);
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

  it("checks a waiting binding at once when its target's run ends through the run status writer, however long that run was", async () => {
    const fixture = await seed();
    // A run of the target that started two days before the request and is still going.
    const targetRunId = randomUUID();
    const twoDaysAgo = new Date(Date.now() - 2 * 24 * 60 * 60 * 1000);
    await db.insert(heartbeatRuns).values({
      id: targetRunId, companyId: fixture.companyId, agentId: fixture.reportId, status: "running",
      createdAt: twoDaysAgo, startedAt: twoDaysAgo, updatedAt: twoDaysAgo,
    });
    const response = await proposeOwn(fixture);
    expect(response.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    const service = createSecretProposalsService(db);
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, response.body.id));
    const [beforeRun] = await service.expiryDeadlines(fixture.companyId);
    expect(beforeRun?.dueAt).toBe(row!.updatedAt.getTime() + 10 * 60 * 1000);

    // The run ends the way the server ends a run.
    await runStatusWriter().setRunStatus(targetRunId, "succeeded", { finishedAt: new Date() });
    const [afterRun] = await service.expiryDeadlines(fixture.companyId);
    expect(afterRun?.dueAt).toBe(row!.updatedAt.getTime());
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1 });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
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

  it("leaves the decision with a person for a company row written without the policy", async () => {
    const fixture = await seed();
    // As an older release or a copied row writes a company: the column default applies.
    const otherId = randomUUID();
    createdCompanyIds.add(otherId);
    await db.execute(sql`
      INSERT INTO companies (id, name, issue_prefix, status)
      VALUES (${otherId}, 'Written without the policy', ${`W${otherId.slice(0, 7)}`.toUpperCase()}, 'active')
    `);
    const [other] = await db.select({ mode: companies.agentSecretBindingPolicy }).from(companies).where(eq(companies.id, otherId));
    expect(other?.mode).toBe("approval");
    await db.update(companies).set({ agentSecretBindingPolicy: other!.mode }).where(eq(companies.id, fixture.companyId));
    const response = await proposeOwn(fixture);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    expect(await cards(fixture)).toHaveLength(1);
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
    const route = `/api/companies/${fixture.companyId}/agent-secret-binding-policy`;
    const { revision } = (await request(boardApp(fixture, "admin")).get(route)).body;
    const marked = await request(boardApp(fixture, "admin"))
      .put(route)
      .send({ personApprovalSecretIds: [fixture.secretId], expectedRevision: revision });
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
    const initial = (await request(admin).get(route)).body;
    expect(initial).toEqual({
      companyId: fixture.companyId, mode: "automatic", personApprovalSecrets: [], revision: expect.any(String),
    });
    const changed = await request(admin).put(route)
      .send({ mode: "approval", personApprovalSecretIds: [fixture.secretId], expectedRevision: initial.revision });
    expect(changed.status).toBe(200);
    expect(changed.body).toEqual({
      companyId: fixture.companyId,
      mode: "approval",
      personApprovalSecrets: [{ id: fixture.secretId, name: "deploy/token", key: "deploy_token" }],
      revision: expect.any(String),
    });
    expect(changed.body.revision).not.toBe(initial.revision);
    expect((await request(admin).get(route)).body).toEqual(changed.body);
    const [logged] = await db.select().from(activityLog).where(and(
      eq(activityLog.companyId, fixture.companyId),
      eq(activityLog.action, "company.agent_secret_binding_policy_updated"),
    ));
    // Who and when only; the mode and the marks stay with the admin-only policy.
    expect(logged).toMatchObject({ actorType: "user", actorId: "admin-user", entityType: "company", details: null });

    const unknown = await request(admin).put(route)
      .send({ personApprovalSecretIds: [randomUUID()], expectedRevision: changed.body.revision });
    expect(unknown.status).toBe(422);
    await secretService(db).remove(fixture.secretId);
    const afterRemoval = (await request(admin).get(route)).body;
    expect(afterRemoval.personApprovalSecrets).toEqual([]);
    expect((await request(admin).put(route)
      .send({ personApprovalSecretIds: [fixture.secretId], expectedRevision: afterRemoval.revision })).status).toBe(422);
  });

  it("shows members and agents only that the policy changed, never its mode or marks, in activity and live events", async () => {
    const fixture = await seed();
    await db.insert(companyMemberships).values({
      companyId: fixture.companyId, principalType: "user", principalId: "member-user", status: "active", membershipRole: "member",
    });
    const route = `/api/companies/${fixture.companyId}/agent-secret-binding-policy`;
    const admin = boardApp(fixture, "admin");
    const { revision } = (await request(admin).get(route)).body;
    const announced: unknown[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(fixture.companyId, (event) => {
      const payload = event.payload as { action?: unknown } | undefined;
      if (payload?.action === "company.agent_secret_binding_policy_updated") announced.push(payload);
    });
    try {
      const changed = await request(admin).put(route)
        .send({ mode: "approval", personApprovalSecretIds: [fixture.secretId], expectedRevision: revision });
      expect(changed.status).toBe(200);
    } finally {
      unsubscribe();
    }
    expect(announced).toEqual([expect.objectContaining({ entityType: "company", details: null })]);

    const withActivity = (app: express.Express) => {
      app.use("/api", activityRoutes(db));
      app.use(errorHandler);
      return app;
    };
    const asMember = express();
    asMember.use(express.json());
    asMember.use((req, _res, next) => {
      req.actor = {
        type: "board", userId: "member-user", companyIds: [fixture.companyId], source: "session",
        memberships: [{ companyId: fixture.companyId, status: "active", membershipRole: "member" }],
      };
      next();
    });
    const asAgent = express();
    asAgent.use(express.json());
    asAgent.use((req, _res, next) => {
      req.actor = { type: "agent", agentId: fixture.reportId, companyId: fixture.companyId, runId: fixture.runId, source: "agent_jwt", keyScope: { kind: "standard" } };
      next();
    });
    for (const app of [withActivity(asMember), withActivity(asAgent)]) {
      const listed = await request(app).get(`/api/companies/${fixture.companyId}/activity?entityType=company`);
      expect(listed.status).toBe(200);
      const changes = (listed.body as Array<{ action: string; details: unknown }>)
        .filter((row) => row.action === "company.agent_secret_binding_policy_updated");
      expect(changes).toEqual([expect.objectContaining({ actorId: "admin-user", details: null })]);
    }
    // The admin still reads the mode and the marks through the policy route.
    expect((await request(admin).get(route)).body).toMatchObject({
      mode: "approval", personApprovalSecrets: [expect.objectContaining({ id: fixture.secretId })],
    });
  });

  it("refuses a save made from a view read before another admin's change, so it cannot remove their mark", async () => {
    const fixture = await seed();
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, fixture.companyId));
    const route = `/api/companies/${fixture.companyId}/agent-secret-binding-policy`;
    const admin = boardApp(fixture, "admin");
    // One admin reads the policy: approval, nothing marked.
    const staleView = (await request(admin).get(route)).body;
    expect(staleView).toMatchObject({ mode: "approval", personApprovalSecrets: [] });
    // Another admin marks the deploy token.
    const marked = await request(admin).put(route)
      .send({ personApprovalSecretIds: [fixture.secretId], expectedRevision: staleView.revision });
    expect(marked.status).toBe(200);

    // The first admin turns the mode to automatic from the stale view. The
    // form's old request (the whole stale list) is refused, and so is the same
    // change sent with the stale revision.
    expect((await request(admin).put(route).send({ mode: "automatic", personApprovalSecretIds: [] })).status).toBe(422);
    expect((await request(admin).put(route)
      .send({ mode: "automatic", personApprovalSecretIds: [], expectedRevision: staleView.revision })).status).toBe(409);
    expect((await request(admin).put(route).send({ mode: "automatic", expectedRevision: staleView.revision })).status).toBe(409);
    expect((await request(admin).get(route)).body).toMatchObject({
      mode: "approval", personApprovalSecrets: [expect.objectContaining({ id: fixture.secretId })],
    });

    // Read again, the same change sends only the mode and keeps the mark.
    const fresh = (await request(admin).get(route)).body;
    const automatic = await request(admin).put(route).send({ mode: "automatic", expectedRevision: fresh.revision });
    expect(automatic.status).toBe(200);
    expect(automatic.body).toMatchObject({
      mode: "automatic", personApprovalSecrets: [expect.objectContaining({ id: fixture.secretId })],
    });
    // The marked secret's next binding still goes to a person.
    const response = await proposeOwn(fixture);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("rejects a waiting binding whose secret id names another company's secret, without showing or applying it", async () => {
    const fixture = await seed();
    const other = await seed();
    await db.update(companySecrets).set({ name: "other-company/credential" }).where(eq(companySecrets.id, other.secretId));
    // The proposal row and the secret row have independent keys, so nothing in
    // the schema stops this pairing; settlement must not trust it.
    const foreign = await insertWaiting(fixture, { targetId: fixture.reportId, configPath: "env.FOREIGN", secretId: other.secretId });

    const service = createSecretProposalsService(db);
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ rejected: 1, card: 0, applied: 0 });
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, foreign.id));
    expect(row).toMatchObject({ status: "rejected", waitsFor: null });
    expect(row!.resolutionReason).toContain("not a secret of this company");
    const interactions = await db.select().from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.companyId, fixture.companyId));
    expect(interactions).toEqual([]);
    expect(JSON.stringify(await db.select().from(activityLog).where(eq(activityLog.companyId, fixture.companyId))))
      .not.toContain("other-company/credential");
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("reaches a due binding behind 50 waiting ones on the next pass", async () => {
    const fixture = await seed();
    const idleReportId = randomUUID();
    await db.insert(agents).values({
      id: idleReportId, companyId: fixture.companyId, name: "Second writer", role: "engineer", adapterType: "codex_local",
      adapterConfig: {}, permissions: {}, status: "idle", reportsTo: fixture.leadId,
    });
    await keepConversation(fixture, fixture.reportId);
    // 50 waiting requests onto a target that stays busy, raised first, and one
    // onto an idle target, raised last; all last checked eleven minutes ago.
    const checkedAt = new Date(Date.now() - 11 * 60 * 1000);
    const raisedAt = (index: number) => new Date(checkedAt.getTime() - (60 - index) * 1000);
    for (let index = 0; index < 50; index += 1) {
      await insertWaiting(fixture, { targetId: fixture.reportId, configPath: `env.BUSY_${index}`, createdAt: raisedAt(index), updatedAt: checkedAt });
    }
    const last = await insertWaiting(fixture, { targetId: idleReportId, configPath: "env.DEPLOY_TOKEN", createdAt: raisedAt(50), updatedAt: checkedAt });

    const service = createSecretProposalsService(db);
    const passes = [await service.settleWaitingBindings(fixture.companyId), await service.settleWaitingBindings(fixture.companyId)];
    expect(passes.reduce((sum, pass) => sum + pass.applied, 0)).toBe(1);
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, last.id));
    expect(row).toMatchObject({ status: "approved", resolvedByPolicy: "automatic", waitsFor: null });
    expect(await agentEnv(idleReportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
    expect(await db.select({ id: companySecretProposals.id }).from(companySecretProposals).where(and(
      eq(companySecretProposals.companyId, fixture.companyId),
      eq(companySecretProposals.status, "pending"),
      eq(companySecretProposals.waitsFor, "target_conversations"),
    ))).toHaveLength(50);
  });

  it("clears the wait marker when a waiting binding is applied, rejected, withdrawn or expires", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const service = createSecretProposalsService(db);
    const marker = async (id: string) => (await db.select({ status: companySecretProposals.status, waitsFor: companySecretProposals.waitsFor })
      .from(companySecretProposals).where(eq(companySecretProposals.id, id)))[0];

    const applied = await proposeOwn(fixture);
    const rejected = await proposeOwn(fixture, { configPath: "env.DEPLOY_TOKEN_REJECTED" });
    const withdrawn = await proposeOwn(fixture, { configPath: "env.DEPLOY_TOKEN_WITHDRAWN" });
    const expired = await proposeOwn(fixture, { configPath: "env.DEPLOY_TOKEN_EXPIRED" });
    for (const response of [applied, rejected, withdrawn, expired]) {
      expect(response.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    }

    await service.transition(fixture.companyId, rejected.body.id, "rejected", { resolvedByUserId: "admin-user", reason: "Not needed" });
    await service.transition(fixture.companyId, withdrawn.body.id, "withdrawn", { proposerAgentId: fixture.leadId });
    await db.update(companySecretProposals).set({ expiresAt: new Date(Date.now() - 1000) })
      .where(eq(companySecretProposals.id, expired.body.id));
    expect(await service.sweepExpiredForCompany(fixture.companyId)).toBe(1);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1 });

    expect(await marker(applied.body.id)).toEqual({ status: "approved", waitsFor: null });
    expect(await marker(rejected.body.id)).toEqual({ status: "rejected", waitsFor: null });
    expect(await marker(withdrawn.body.id)).toEqual({ status: "withdrawn", waitsFor: null });
    expect(await marker(expired.body.id)).toEqual({ status: "expired", waitsFor: null });
    const listed = await request(agentApp(fixture)).get("/api/agents/me/secret-proposals");
    for (const view of listed.body.proposals as Array<{ status: string; waitsFor: unknown; waitingNote: unknown }>) {
      expect(view).toMatchObject({ waitsFor: null, waitingNote: null });
    }
  });

  // Keep this case last: it checks what every case before it left behind.
  it("leaves every row it did not create, on a shared test database too", async () => {
    expect(await db.select({ id: companies.id }).from(companies).where(eq(companies.id, bystander.companyId))).toHaveLength(1);
    expect(await db.select({ id: agents.id }).from(agents).where(eq(agents.id, bystander.agentId))).toHaveLength(1);
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, bystander.runId))).toHaveLength(1);
    expect(await db.select({ id: issues.id }).from(issues).where(eq(issues.id, bystander.issueId))).toHaveLength(1);
    expect(await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.companyId, bystander.companyId))).toHaveLength(1);
    expect(await db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(eq(agentTaskSessions.companyId, bystander.companyId))).toHaveLength(1);
    expect(await db.select({ id: activityLog.id }).from(activityLog).where(eq(activityLog.companyId, bystander.companyId))).toHaveLength(1);
  });
});
