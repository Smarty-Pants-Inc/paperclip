// test-budget:allow-standalone-db: the agent secret binding policy is fork-only; its cases stay out of the upstream secret-proposals-routes file.
import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq, getTableName, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agentConfigRevisions,
  agentTaskSessions,
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  chatEndpoints,
  chatSlackRegistrations,
  projects,
  companySecretBindingApprovalRequirements,
  companySecretBindingUnsortedSecrets,
  companySecretBindings,
  companySecretProposals,
  companySecretProviderConfigs,
  companySecretVersions,
  companySecrets,
  companySkills,
  connectionGrants,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueThreadInteractions,
  issues,
  toolApplications,
  toolConnections,
  userCompanyPreferences,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { activityRoutes } from "../routes/activity.js";
import { issueRoutes } from "../routes/issues.js";
import { secretRoutes } from "../routes/secrets.js";
import { agentService } from "../services/agents.js";
import { companyService } from "../services/companies.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { createSecretProposalsService } from "../services/secret-proposals.js";
import { secretService } from "../services/secrets.js";
import { secretReferenceColumns } from "../services/secret-reference-columns.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const externalTestDatabase = resolveExternalTestDatabaseUrl("PAPERCLIP_SECRET_PROPOSAL_TEST_DATABASE_URL");

// A real database and the server's own routes and services; nothing is mocked.
// Without a database the suite fails rather than skips.
describe("agent secret binding policy", () => {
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
    const support = await getEmbeddedPostgresTestSupport();
    if (!support.supported) {
      throw new Error(`This suite needs a test database; no external one is set and embedded PostgreSQL is not supported here: ${support.reason ?? "no reason given"}`);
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
    await db.delete(connectionGrants).where(inArray(connectionGrants.companyId, ids));
    await db.delete(chatEndpoints).where(inArray(chatEndpoints.companyId, ids));
    await db.delete(toolConnections).where(inArray(toolConnections.companyId, ids));
    await db.delete(toolApplications).where(inArray(toolApplications.companyId, ids));
    await db.delete(companySecretVersions).where(inArray(companySecretVersions.secretId, secretIds));
    await db.delete(companySecrets).where(inArray(companySecrets.companyId, ids));
    await db.delete(companySecretProviderConfigs).where(inArray(companySecretProviderConfigs.companyId, ids));
    await db.delete(issues).where(inArray(issues.companyId, ids));
    await db.delete(projects).where(inArray(projects.companyId, ids));
    await db.delete(agentTaskSessions).where(inArray(agentTaskSessions.companyId, ids));
    await db.delete(userCompanyPreferences).where(inArray(userCompanyPreferences.companyId, ids));
    await db.delete(companyMemberships).where(inArray(companyMemberships.companyId, ids));
    // A person who closes a task ends its run, which leaves events and wakes.
    await db.delete(heartbeatRunEvents).where(inArray(heartbeatRunEvents.companyId, ids));
    await db.delete(heartbeatRuns).where(inArray(heartbeatRuns.companyId, ids));
    await db.delete(agentWakeupRequests).where(inArray(agentWakeupRequests.companyId, ids));
    await db.delete(agentConfigRevisions).where(inArray(agentConfigRevisions.companyId, ids));
    await db.delete(agents).where(inArray(agents.companyId, ids));
    await db.delete(companySkills).where(inArray(companySkills.companyId, ids));
    await db.delete(companies).where(inArray(companies.id, ids));
    await db.delete(authUsers).where(inArray(authUsers.id, ids.map((id) => `binding-${id}`)));
  }

  /**
   * Rows of a company this suite does not create, as another suite sharing an
   * external test database would leave them. The last case checks that they
   * are all still there.
   */
  const bystander = { companyId: randomUUID(), agentId: randomUUID(), runId: randomUUID(), issueId: randomUUID(), secretId: "" };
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
    // A secret with a name a case also uses, and a settled request: a read
    // that is not limited to the case's own company sees them.
    const secret = await secretService(db).create(bystander.companyId, {
      name: "vendor/token", key: "BYSTANDER_VENDOR_TOKEN", provider: "local_encrypted", value: "bystander-value",
    });
    bystander.secretId = secret.id;
    await db.insert(companySecretProposals).values({
      companyId: bystander.companyId, kind: "binding", justification: "Not this suite's", secretId: secret.id,
      targetType: "agent", targetId: bystander.agentId, configPath: "env.VENDOR_TOKEN",
      bindingTargetPolicySnapshot: "self_and_reports", proposerAncestorIdsSnapshot: [], targetAncestorIdsSnapshot: [],
      proposedByAgentId: bystander.agentId, originIssueId: bystander.issueId, originRunId: bystander.runId,
      status: "rejected", resolvedAt: new Date(), resolutionReason: "Not this suite's",
      expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000),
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
   * not hold \`vendor/key\`. A company admin has sorted both as fine for agents.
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
    const responsibleUserId = `binding-${companyId}`;
    await db.insert(authUsers).values({
      id: responsibleUserId, name: "Member", email: `${responsibleUserId}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: responsibleUserId, status: "active", membershipRole: "member",
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId: leadId, status: "running", responsibleUserId, contextSnapshot: { issueId },
    });
    await db.insert(issues).values({
      id: issueId, companyId, title: "Needs a key", identifier: `BP-${companyId.slice(0, 4)}`, status: "in_progress",
      responsibleUserId, executionRunId: runId,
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
    await sortedFineForAgents(secret.id);
    await sortedFineForAgents(notHeld.id);
    return { companyId, leadId, reportId, peerId, runId, issueId, responsibleUserId, secretId: secret.id, notHeldSecretId: notHeld.id };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;
  /** As a company admin's sort of a secret as fine for agents leaves it: off the list of secrets not sorted yet. */
  async function sortedFineForAgents(secretId: string) {
    await db.delete(companySecretBindingUnsortedSecrets).where(eq(companySecretBindingUnsortedSecrets.secretId, secretId));
  }

  function agentApp(fixture: Fixture, agentId = fixture.leadId, runId = fixture.runId) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "agent", agentId, companyId: fixture.companyId, runId, source: "agent_jwt",
        keyScope: { kind: "standard" }, onBehalfOfUserId: fixture.responsibleUserId,
      };
      next();
    });
    app.use("/api", secretRoutes(db));
    app.use(errorHandler);
    return app;
  }

  function boardApp(fixture: { companyId: string }, role: "admin" | "member") {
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
  /** Every proposal row of the case's own company. */
  const proposalsOf = (fixture: Fixture) => db.select().from(companySecretProposals)
    .where(eq(companySecretProposals.companyId, fixture.companyId));
  /** A person deciding through the board routes, as the board of the upstream suite does. */
  function personApp(fixture: Fixture) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: "board-user", companyIds: [fixture.companyId], source: "local_implicit" };
      next();
    });
    app.use("/api", secretRoutes(db));
    app.use(errorHandler);
    return app;
  }
  /** The same person on the task thread: the card's accept button posts to the issue routes. */
  function threadApp(fixture: Fixture) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: "board-user", companyIds: [fixture.companyId], source: "local_implicit" };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(path.join(secretsTmpDir, "storage")))));
    app.use(errorHandler);
    return app;
  }
  const acceptCard = (fixture: Fixture, cardId: string) => request(threadApp(fixture))
    .post(`/api/issues/${fixture.issueId}/interactions/${cardId}/accept`).send({});
  /** The backends (at least `waiters`) waiting for a lock that `pid`'s transaction holds, read from the server's lock table; no timer. */
  const blockedBy = async (pid: number, waiters = 1) => {
    for (let check = 0; check < 100_000; check += 1) {
      const rows = await db.execute<{ pid: number }>(sql`
        select pid from pg_stat_activity where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))
      `);
      if (rows.length >= waiters) return rows.map((row) => row.pid);
    }
    throw new Error(`Fewer than ${waiters} backends waited for backend ${pid}`);
  };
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
  /**
   * Saves the lead's whole configuration through the server's agent
   * configuration writer, as a person's PATCH of the agent does: it writes the
   * configuration and replaces the lead's binding rows with new ones.
   */
  async function saveLeadConfig(fixture: Fixture, adapterConfig: Record<string, unknown>) {
    const saved = await agentService(db).update(fixture.leadId, { adapterConfig }, {
      recordRevision: { createdByUserId: "board-user", source: "patch" },
    });
    expect(saved).toBeTruthy();
  }
  const leadConfig = async (fixture: Fixture) => {
    const [row] = await db.select({ adapterConfig: agents.adapterConfig }).from(agents).where(eq(agents.id, fixture.leadId));
    return { ...(row?.adapterConfig as Record<string, unknown>) };
  };
  const leadBindingIds = async (fixture: Fixture) => (await db.select({ id: companySecretBindings.id })
    .from(companySecretBindings)
    .where(and(eq(companySecretBindings.companyId, fixture.companyId), eq(companySecretBindings.targetId, fixture.leadId))))
    .map((row) => row.id).sort();
  /** A company admin's view of the policy, read through its route. */
  const readPolicy = async (fixture: Fixture) => {
    const response = await request(boardApp(fixture, "admin")).get(`/api/companies/${fixture.companyId}/agent-secret-binding-policy`);
    expect(response.status).toBe(200);
    return response.body as { mode: string; revision: string; unsortedSecrets?: Array<{ id: string }>; personApprovalSecrets: Array<{ id: string }> };
  };
  /** A company secret no admin has sorted yet, as migration 0656 and its trigger leave it. */
  async function existedAtInstall(fixture: Fixture, secretId: string) {
    await db.insert(companySecretBindingUnsortedSecrets).values({ secretId, companyId: fixture.companyId }).onConflictDoNothing();
  }
  const sortSecret = (fixture: Fixture, role: "admin" | "member", revision: string, secretId: string, as: string) =>
    request(boardApp(fixture, role)).put(`/api/companies/${fixture.companyId}/agent-secret-binding-policy`)
      .send({ expectedRevision: revision, sort: [{ secretId, as }] });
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
      requestedOnIssueId: fixture.issueId, requestedForUserId: fixture.responsibleUserId,
      waitsFor: "target_conversations", expiresAt: new Date(Date.now() + 24 * 60 * 60 * 1000),
      ...(input.createdAt ? { createdAt: input.createdAt } : {}),
      ...(input.updatedAt ? { updatedAt: input.updatedAt } : {}),
    }).returning();
    return row!;
  }
  /**
   * Every way a connection holds a secret as its own credential: in a tool
   * connection's or a connection grant's credential secret references, in a
   * tool connection's credential references (a header here), or as a binding
   * onto a tool connection. `sign_in_token` is a grant's OAuth access token.
   */
  type CredentialHolder = "connection" | "grant" | "connection_header" | "connection_binding" | "sign_in_token";
  const CREDENTIAL_HOLDERS = ["connection", "grant", "connection_header", "connection_binding"] as const;
  /** A new connection in the fixture's company that uses the secret as its own credential, held as `holder` says. */
  async function useAsConnectionCredential(fixture: Fixture, secretId: string, holder: CredentialHolder) {
    const [application] = await db.insert(toolApplications).values({
      companyId: fixture.companyId, name: `Vault ${randomUUID().slice(0, 8)}`, type: "rest_api",
    }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: fixture.companyId, applicationId: application!.id, name: "Vault", uid: `vault-${randomUUID()}`,
      transport: "rest_api", authKind: "api_key",
      credentialSecretRefs: holder === "connection"
        ? [{ secretId, versionSelector: "latest", configPath: "credentials.api_key", required: true }]
        : [],
      credentialRefs: holder === "connection_header"
        ? [{ name: "Authorization", secretId, version: "latest", placement: "header", key: "Authorization", prefix: "Bearer " }]
        : [],
    }).returning();
    if (holder === "grant" || holder === "sign_in_token") {
      await db.insert(connectionGrants).values({
        companyId: fixture.companyId, connectionId: connection!.id, kind: "organization", isDefault: true,
        credentialSecretRefs: [{
          secretId, versionSelector: "latest", required: true,
          configPath: holder === "grant" ? "headers.Authorization" : "oauth.access_token",
        }],
      });
    }
    if (holder === "connection_binding") {
      await db.insert(companySecretBindings).values({
        companyId: fixture.companyId, secretId, targetType: "tool_connection", targetId: connection!.id,
        configPath: "credentials.bot_token",
      });
    }
    return connection!.id;
  }

  it("applies at once a binding the proposer names by its own sourceConfigPath, onto a report, with no card", async () => {
    const fixture = await seed();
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
        sourceConfigPath: OWN_SOURCE,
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

    // The proposer now also holds the same secret at "latest" under another path.
    // A request that names no binding of its own (by secretId) finds no single
    // version the proposer uses, so the target gets the latest, with no card.
    await keepConversation(fixture, fixture.reportId);
    const waiting = await propose(fixture, {
      secretId: fixture.secretId, targetAgentId: fixture.reportId, configPath: "env.DEPLOY_TOKEN_2",
    });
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
    expect(duringRun.body.waitingNote).toContain("It is attached by itself once Writer's open conversations and unfinished runs have all ended");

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
    expect(approved?.details).toMatchObject({ sourceConfigPath: null, versionSelector: "latest" });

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
    expect(approved?.details).toMatchObject({ sourceConfigPath: OWN_SOURCE, versionSelector: 1 });
    expect(await cards(fixture)).toEqual([]);
  });

  it("applies a secret named by its id while a person's approval writes the proposer's own bindings, and neither fails", async () => {
    const fixture = await seed();
    // A card onto the lead itself: the vendor key existed at the install and is not sorted yet.
    await existedAtInstall(fixture, fixture.notHeldSecretId);
    const card = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.leadId, configPath: "env.VENDOR_KEY",
    });
    expect(card.body).toMatchObject({ status: "pending", waitsFor: null, interactionId: expect.any(String) });

    // A reader holds the lead's binding row for share, so the person's
    // approval stops after it has locked the company's agent rows and before
    // it replaces the lead's binding rows.
    const readerPid = Promise.withResolvers<number>();
    const releaseReader = Promise.withResolvers<void>();
    const reader = db.transaction(async (tx) => {
      await tx.select({ id: companySecretBindings.id }).from(companySecretBindings)
        .where(eq(companySecretBindings.targetId, fixture.leadId)).for("share");
      const [backend] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      readerPid.resolve(backend!.pid);
      await releaseReader.promise;
    });
    const heldBy = await Promise.race([readerPid.promise, reader.then(() => { throw new Error("The reader ended early"); })]);
    const approved = request(personApp(fixture))
      .post(`/api/companies/${fixture.companyId}/secret-proposals/${card.body.id}/approve`)
      .send({}).then((response) => response);
    const asked = Promise.resolve().then(async () => {
      const [approverPid] = await blockedBy(heldBy);
      // Meanwhile the lead asks for its deploy token, by the secret's id, for its report.
      const response = propose(fixture, {
        secretId: fixture.secretId, targetAgentId: fixture.reportId, configPath: "env.DEPLOY_TOKEN",
      }).then((result) => result);
      try {
        // The request reaches a lock the approval holds, and waits there.
        await blockedBy(approverPid!);
      } finally {
        releaseReader.resolve();
      }
      return response;
    });
    const settled = Promise.allSettled([approved, asked]);
    try {
      await settled;
    } finally {
      releaseReader.resolve();
      await reader;
    }

    const [approval, binding] = await settled;
    const failures = [approval, binding].flatMap((result) => result.status === "rejected" ? [String(result.reason)] : []);
    expect({
      approval: approval.status === "fulfilled" ? approval.value.status : "rejected",
      request: binding.status === "fulfilled" ? binding.value.status : "rejected",
    }, failures.join("\n")).toEqual({ approval: 200, request: 201 });
    expect(binding.status === "fulfilled" ? binding.value.body : null)
      .toMatchObject({ status: "approved", resolvedByPolicy: "automatic", interactionId: null });
    expect(await agentEnv(fixture.leadId)).toEqual({
      VENDOR_KEY: expect.objectContaining({ type: "secret_ref", secretId: fixture.notHeldSecretId }),
    });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: "latest" }),
    });
  });

  it("holds a binding onto a target with a kept conversation, with no card, and applies it once that conversation ends", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const response = await proposeOwn(fixture);

    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: "target_conversations" });
    expect(response.body.waitingNote).toContain("It is attached by itself once Writer's open conversations and unfinished runs have all ended");
    expect(response.body.waitingNote).toContain("1Password");
    expect(response.body.waitingNote).toContain("It ends without being attached when the task it was asked on is finished or cancelled, also when the asking agent finishes it");
    expect(response.body.waitingNote).toContain("ask a person to attach it in Writer's settings");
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

  it("checks a waiting binding at once when its target's run ends, however long that run was", async () => {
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

    // The run ends: its row records that it finished now.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, targetRunId));
    const [afterRun] = await service.expiryDeadlines(fixture.companyId);
    expect(afterRun?.dueAt).toBe(row!.updatedAt.getTime());
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1 });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
  });

  it("gives a waiting binding a person's card when the policy turns to approval meanwhile, and the card keeps the hold", async () => {
    const fixture = await seed();
    await keepConversation(fixture, fixture.reportId);
    const response = await proposeOwn(fixture);
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, fixture.companyId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1 });
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, response.body.id));
    // The policy no longer applies it by itself, but the target is still busy: the card keeps the hold.
    expect(row).toMatchObject({ status: "pending", waitsFor: null, approvalWaitsFor: "target_conversations" });
    const [card] = await cards(fixture);
    expect(card).toMatchObject({ title: "Confirm secret binding" });
    expect(card!.summary).toContain("It can be approved once Writer's open conversations and unfinished runs have ended");
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("refuses a person's approval of a card that waited while its target is still busy (409), and writes nothing", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture);
    expect(waiting.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, fixture.companyId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1 });
    const [before] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id));
    const actionsBefore = await actions(fixture);

    const early = await request(personApp(fixture))
      .post(`/api/companies/${fixture.companyId}/secret-proposals/${waiting.body.id}/approve`)
      .send({});
    expect(early.status).toBe(409);
    expect(early.body.details).toMatchObject({ code: "secret_binding_target_busy" });
    expect(await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id)))
      .toEqual([before]);
    expect(await agentEnv(fixture.reportId)).toEqual({});
    expect(await db.select().from(companySecretBindings).where(and(
      eq(companySecretBindings.companyId, fixture.companyId),
      eq(companySecretBindings.targetId, fixture.reportId),
    ))).toEqual([]);
    expect(await actions(fixture)).toEqual(actionsBefore);

    // An unfinished run of the target holds it too, after the conversation ends.
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    await db.insert(heartbeatRuns).values({ id: randomUUID(), companyId: fixture.companyId, agentId: fixture.reportId, status: "queued" });
    const stillBusy = await request(personApp(fixture))
      .post(`/api/companies/${fixture.companyId}/secret-proposals/${waiting.body.id}/approve`)
      .send({});
    expect(stillBusy.status).toBe(409);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("approves the same card once the target it waited for is free", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture);
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, fixture.companyId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1 });
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));

    const approved = await request(personApp(fixture))
      .post(`/api/companies/${fixture.companyId}/secret-proposals/${waiting.body.id}/approve`)
      .send({});
    expect(approved.status).toBe(200);
    expect(approved.body).toMatchObject({
      status: "approved", resolvedByPolicy: null, resolvedByUserId: "board-user", waitsFor: null, approvalWaitsFor: null,
      appliedBindingConfigPath: "env.DEPLOY_TOKEN",
    });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
    const [card] = await cards(fixture);
    expect(card).toMatchObject({ status: "accepted" });
  });

  it("refuses a person's acceptance of a card that waited, on the task thread, while its target is still busy (409); the card and its request stay pending", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture);
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, fixture.companyId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1 });
    const [card] = await cards(fixture);
    const [before] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id));
    const actionsBefore = await actions(fixture);
    const commentsBefore = await db.select().from(issueComments).where(eq(issueComments.issueId, fixture.issueId));

    const early = await acceptCard(fixture, card!.id);
    expect(early.status).toBe(409);
    expect(early.body.details).toMatchObject({ code: "secret_binding_target_busy" });
    expect(await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id)))
      .toEqual([before]);
    expect(await cards(fixture)).toEqual([card]);
    expect(await agentEnv(fixture.reportId)).toEqual({});
    expect(await actions(fixture)).toEqual(actionsBefore);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, fixture.issueId))).toEqual(commentsBefore);

    // Once the target is free, the same card applies the binding.
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    const accepted = await acceptCard(fixture, card!.id);
    expect(accepted.status).toBe(200);
    expect(accepted.body).toMatchObject({ status: "accepted", result: { secretProposal: { status: "executed" } } });
    expect(await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id)))
      .toMatchObject([{ status: "approved", approvalWaitsFor: null, appliedBindingConfigPath: "env.DEPLOY_TOKEN" }]);
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
  });

  it("keeps a card's request pending, not rejected, when its target becomes busy while the card is being accepted", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture);
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, fixture.companyId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1 });
    const [card] = await cards(fixture);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));

    // The target is free when the person accepts. A run of the target is
    // queued meanwhile: its transaction holds the target's row for share, so
    // the approval stops at the company's agent rows until the run is saved.
    const runId = randomUUID();
    const queuerPid = Promise.withResolvers<number>();
    const releaseQueuer = Promise.withResolvers<void>();
    const queuer = db.transaction(async (tx) => {
      await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, fixture.reportId)).for("share");
      await tx.insert(heartbeatRuns).values({ id: runId, companyId: fixture.companyId, agentId: fixture.reportId, status: "queued" });
      const [backend] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      queuerPid.resolve(backend!.pid);
      await releaseQueuer.promise;
    });
    const heldBy = await Promise.race([queuerPid.promise, queuer.then(() => { throw new Error("The queued run was saved early"); })]);
    const accepted = acceptCard(fixture, card!.id).then((response) => response);
    try {
      await blockedBy(heldBy);
    } finally {
      releaseQueuer.resolve();
      await queuer;
    }
    const response = await accepted;

    // The approval saw the busy target in the transaction that writes, so it
    // wrote no binding; the request stays pending, not rejected.
    expect(response.status).toBe(200);
    expect(response.body).toMatchObject({
      status: "accepted", result: { secretProposal: { status: "failed", errorCode: "secret_binding_target_busy" } },
    });
    expect(await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id)))
      .toMatchObject([{ status: "pending", approvalWaitsFor: "target_conversations", resolvedAt: null }]);
    expect(await agentEnv(fixture.reportId)).toEqual({});

    // Once that run ends, a person approves the request in Requests.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, runId));
    const approved = await request(personApp(fixture))
      .post(`/api/companies/${fixture.companyId}/secret-proposals/${waiting.body.id}/approve`)
      .send({});
    expect(approved.status).toBe(200);
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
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
    expect(await proposalsOf(fixture)).toEqual([]);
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

  it("gives a person's card, applying nothing, when a lead asks to attach a connection's own credential to itself or a report", async () => {
    const fixture = await seed();
    for (const holder of CREDENTIAL_HOLDERS) {
      const envKey = `VAULT_${holder.toUpperCase()}`;
      const secret = await secretService(db).create(fixture.companyId, {
        name: `vault/${holder}`, key: envKey, provider: "local_encrypted", value: `connection-credential-${holder}`,
      });
      await useAsConnectionCredential(fixture, secret.id, holder);
      // Onto a report with no open conversation, and onto the lead itself during its own run.
      const forReport = await propose(fixture, { secretId: secret.id, targetAgentId: fixture.reportId, configPath: `env.${envKey}` });
      const forItself = await propose(fixture, { secretId: secret.id, configPath: `env.${envKey}` });
      for (const response of [forReport, forItself]) {
        expect(response.status, holder).toBe(201);
        expect(response.body, holder).toMatchObject({
          status: "pending", resolvedByPolicy: null, waitsFor: null, appliedBindingConfigPath: null,
        });
      }
    }
    // Holding the secret itself makes no difference: the lead's own deploy token, once a connection uses it.
    await useAsConnectionCredential(fixture, fixture.secretId, "grant");
    const own = await proposeOwn(fixture);
    expect(own.status).toBe(201);
    expect(own.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });

    expect(await cards(fixture)).toEqual(Array.from({ length: 9 }, () => expect.objectContaining({
      title: "Confirm secret binding", effectiveResolverPolicy: "human_only",
    })));
    expect(await agentEnv(fixture.reportId)).toEqual({});
    expect(await agentEnv(fixture.leadId)).toEqual({});
    expect(await actions(fixture)).not.toContain("secret.proposal.approved");
    expect(await actions(fixture)).not.toContain("secret.proposal.waiting");

    // A connection's sign-in token is still refused outright: nothing saved and no card.
    const signIn = await secretService(db).create(fixture.companyId, {
      name: "vault/sign-in", key: "VAULT_SIGN_IN", provider: "local_encrypted", value: "connection-sign-in-token",
    });
    await useAsConnectionCredential(fixture, signIn.id, "sign_in_token");
    const refused = await propose(fixture, { secretId: signIn.id, targetAgentId: fixture.reportId, configPath: "env.VAULT_SIGN_IN" });
    expect(refused.status).toBe(403);
    expect((await proposalsOf(fixture)).filter((row) => row.secretId === signIn.id)).toEqual([]);
    expect(await cards(fixture)).toHaveLength(9);
  });

  it("gives a waiting binding a person's card when its secret became a connection's credential while it waited", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const response = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.reportId, configPath: "env.VENDOR_KEY",
    });
    expect(response.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    expect(await cards(fixture)).toEqual([]);

    await useAsConnectionCredential(fixture, fixture.notHeldSecretId, "connection");
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId))
      .toMatchObject({ card: 1, applied: 0, rejected: 0 });
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, response.body.id));
    expect(row).toMatchObject({ status: "pending", waitsFor: null, resolvedByPolicy: null });
    expect(await cards(fixture)).toEqual([expect.objectContaining({ title: "Confirm secret binding" })]);
    expect(await actions(fixture)).toContain("secret.proposal.waiting_ended");
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("decides by what the connections hold, not by a name: a secret only named like a connection key still applies with no card", async () => {
    const fixture = await seed();
    // Named like a connection's key, but no connection or grant uses it.
    const lookalike = await secretService(db).create(fixture.companyId, {
      name: "vault/service-account-token", key: "OP_SERVICE_ACCOUNT_TOKEN", provider: "local_encrypted", value: "an-ordinary-value",
    });
    await sortedFineForAgents(lookalike.id);
    // Plainly named, but a connection's grant holds it as its credential.
    await useAsConnectionCredential(fixture, fixture.notHeldSecretId, "grant");

    const ordinary = await propose(fixture, {
      secretId: lookalike.id, targetAgentId: fixture.reportId, configPath: "env.OP_SERVICE_ACCOUNT_TOKEN",
    });
    expect(ordinary.status).toBe(201);
    expect(ordinary.body).toMatchObject({
      status: "approved", resolvedByPolicy: "automatic", interactionId: null, appliedBindingConfigPath: "env.OP_SERVICE_ACCOUNT_TOKEN",
    });
    expect(await cards(fixture)).toEqual([]);

    const credential = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.reportId, configPath: "env.VENDOR_KEY",
    });
    expect(credential.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await agentEnv(fixture.reportId)).toEqual({
      OP_SERVICE_ACCOUNT_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: lookalike.id, version: "latest" }),
    });
  });

  it("still applies a connection's credential when a person approves its card", async () => {
    const fixture = await seed();
    await useAsConnectionCredential(fixture, fixture.notHeldSecretId, "grant");
    const response = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.reportId, configPath: "env.VENDOR_KEY",
    });
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await agentEnv(fixture.reportId)).toEqual({});

    const approved = await request(personApp(fixture))
      .post(`/api/companies/${fixture.companyId}/secret-proposals/${response.body.id}/approve`)
      .send({});
    expect(approved.status).toBe(200);
    expect(approved.body).toMatchObject({
      status: "approved", resolvedByPolicy: null, resolvedByUserId: "board-user", appliedBindingConfigPath: "env.VENDOR_KEY",
    });
    expect(await agentEnv(fixture.reportId)).toEqual({
      VENDOR_KEY: expect.objectContaining({ type: "secret_ref", secretId: fixture.notHeldSecretId }),
    });
  });

  it("passes on the version of the binding a request named when it applies later, and gives a person's card once that binding is gone", async () => {
    const fixture = await seed();
    // The lead holds the deploy token twice: its named binding pinned to version 1,
    // and another at "latest", which now resolves to version 2.
    await pinOwnBinding(fixture, 1);
    await secretService(db).rotate(fixture.secretId, { value: "binding-policy-second-value" });
    await secretService(db).createBinding({
      companyId: fixture.companyId, secretId: fixture.secretId, targetType: "agent", targetId: fixture.leadId,
      configPath: "access.deploy_token_latest",
    });
    await db.update(agents).set({
      adapterConfig: {
        ...(await leadConfig(fixture)),
        "access.deploy_token_latest": { type: "secret_ref", secretId: fixture.secretId, version: "latest" },
      },
    }).where(eq(agents.id, fixture.leadId));
    const busyId = randomUUID();
    await db.insert(agents).values({
      id: busyId, companyId: fixture.companyId, name: "Busy writer", role: "engineer", adapterType: "codex_local",
      adapterConfig: {}, permissions: {}, status: "idle", reportsTo: fixture.leadId,
    });

    // An idle report gets version 1 at once.
    const idle = await proposeOwn(fixture);
    expect(idle.body).toMatchObject({ status: "approved", resolvedByPolicy: "automatic" });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: 1 }),
    });

    // A busy report gets the same version once its conversation ends.
    const service = createSecretProposalsService(db);
    const firstTask = await keepConversation(fixture, busyId);
    const later = await proposeOwn(fixture, { targetAgentId: busyId });
    expect(later.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    const [stored] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, later.body.id));
    expect(stored).toMatchObject({ sourceConfigPath: OWN_SOURCE, sourceVersionSelector: "1" });
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, firstTask));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1, card: 0 });
    expect(await agentEnv(busyId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: 1 }),
    });

    // If the named binding is gone by then, a person decides; nothing falls back to another binding.
    const secondTask = await keepConversation(fixture, busyId);
    const orphaned = await proposeOwn(fixture, { targetAgentId: busyId, configPath: "env.DEPLOY_TOKEN_AGAIN" });
    expect(orphaned.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    const { [OWN_SOURCE]: _removed, ...withoutSource } = await leadConfig(fixture);
    await saveLeadConfig(fixture, withoutSource);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, secondTask));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1, applied: 0 });
    const [row] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, orphaned.body.id));
    expect(row).toMatchObject({ status: "pending", waitsFor: null, resolvedByPolicy: null });
    expect(await agentEnv(busyId)).not.toHaveProperty("DEPLOY_TOKEN_AGAIN");
  });

  it("refuses a person's approval of a binding that waits for its target, and writes nothing", async () => {
    const fixture = await seed();
    const taskId = await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture);
    expect(waiting.body).toMatchObject({ status: "pending", waitsFor: "target_conversations", interactionId: null });
    const [before] = await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id));
    const actionsBefore = await actions(fixture);

    const early = await request(personApp(fixture))
      .post(`/api/companies/${fixture.companyId}/secret-proposals/${waiting.body.id}/approve`)
      .send({});
    expect(early.status).toBe(409);
    expect(early.body.details).toMatchObject({ code: "secret_binding_waits_for_target" });
    expect(await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, waiting.body.id)))
      .toEqual([before]);
    expect(await agentEnv(fixture.reportId)).toEqual({});
    expect(await db.select().from(companySecretBindings).where(and(
      eq(companySecretBindings.companyId, fixture.companyId),
      eq(companySecretBindings.targetId, fixture.reportId),
    ))).toEqual([]);
    expect(await actions(fixture)).toEqual(actionsBefore);
    expect(await cards(fixture)).toEqual([]);

    // It still applies by itself once the conversation ends.
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1 });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId }),
    });
  });

  it("refuses a change of the mode alone that does not name the revision it was read at", async () => {
    const fixture = await seed();
    const route = `/api/companies/${fixture.companyId}/agent-secret-binding-policy`;
    const admin = boardApp(fixture, "admin");
    const read = (await request(admin).get(route)).body;
    const blind = await request(admin).put(route).send({ mode: "approval" });
    expect(blind.status).toBe(422);
    expect(blind.body.error).toContain("expectedRevision");
    expect((await request(admin).get(route)).body).toEqual(read);
    const named = await request(admin).put(route).send({ mode: "approval", expectedRevision: read.revision });
    expect(named.status).toBe(200);
    expect(named.body).toMatchObject({ mode: "approval" });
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
    expect(await db.select().from(companySecrets).where(and(
      eq(companySecrets.companyId, fixture.companyId),
      eq(companySecrets.name, "vendor/token"),
    ))).toEqual([]);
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
    expect(await proposalsOf(fixture)).toEqual([]);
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
    expect(await proposalsOf(fixture)).toEqual([]);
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
      companyId: fixture.companyId, mode: "automatic", personApprovalSecrets: [], unsortedSecrets: [], revision: expect.any(String),
    });
    const changed = await request(admin).put(route)
      .send({ mode: "approval", personApprovalSecretIds: [fixture.secretId], expectedRevision: initial.revision });
    expect(changed.status).toBe(200);
    expect(changed.body).toEqual({
      companyId: fixture.companyId,
      mode: "approval",
      personApprovalSecrets: [{ id: fixture.secretId, name: "deploy/token", key: "deploy_token" }],
      unsortedSecrets: [],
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
  it("gives a person's card, in automatic mode, for a secret that existed at the install and is not sorted yet", async () => {
    const fixture = await seed();
    await existedAtInstall(fixture, fixture.notHeldSecretId);
    expect(await readPolicy(fixture)).toMatchObject({
      mode: "automatic",
      unsortedSecrets: [expect.objectContaining({ id: fixture.notHeldSecretId, name: "vendor/key" })],
      personApprovalSecrets: [],
    });
    const response = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.reportId, configPath: "env.VENDOR_KEY",
    });
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("applies a binding with no card once a company admin sorts the secret as fine for agents", async () => {
    const fixture = await seed();
    await existedAtInstall(fixture, fixture.notHeldSecretId);
    const before = await readPolicy(fixture);
    const sorted = await sortSecret(fixture, "admin", before.revision, fixture.notHeldSecretId, "fine_for_agents");
    expect(sorted.status).toBe(200);
    expect(sorted.body).toMatchObject({ mode: "automatic", unsortedSecrets: [], personApprovalSecrets: [] });
    // The revision covers the list of secrets not yet sorted: a sort alone changes it.
    expect(sorted.body.revision).not.toBe(before.revision);
    const response = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.reportId, configPath: "env.VENDOR_KEY",
    });
    expect(response.body).toMatchObject({ status: "approved", resolvedByPolicy: "automatic" });
    expect(await cards(fixture)).toEqual([]);
    expect(await agentEnv(fixture.reportId)).toEqual({
      VENDOR_KEY: expect.objectContaining({ type: "secret_ref", secretId: fixture.notHeldSecretId, version: "latest" }),
    });
    // The company activity says only that the policy changed.
    const updated = (await db.select().from(activityLog).where(eq(activityLog.companyId, fixture.companyId)))
      .filter((row) => row.action === "company.agent_secret_binding_policy_updated");
    expect(updated).toEqual([expect.objectContaining({ actorType: "user", actorId: "admin-user", details: null })]);
  });

  it("keeps the card for a secret sorted as client data, and gives a waiting binding a person's card when its secret is marked meanwhile", async () => {
    const fixture = await seed();
    await existedAtInstall(fixture, fixture.notHeldSecretId);
    await existedAtInstall(fixture, fixture.secretId);
    const read = await readPolicy(fixture);
    const clientData = await sortSecret(fixture, "admin", read.revision, fixture.notHeldSecretId, "client_data");
    expect(clientData.status).toBe(200);
    expect(clientData.body).toMatchObject({
      unsortedSecrets: [expect.objectContaining({ id: fixture.secretId })],
      personApprovalSecrets: [expect.objectContaining({ id: fixture.notHeldSecretId })],
    });
    const carded = await propose(fixture, {
      secretId: fixture.notHeldSecretId, targetAgentId: fixture.reportId, configPath: "env.VENDOR_KEY",
    });
    expect(carded.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    expect(await cards(fixture)).toHaveLength(1);

    // The deploy token, sorted as fine for agents, waits for the report's conversation.
    const fine = await sortSecret(fixture, "admin", clientData.body.revision, fixture.secretId, "fine_for_agents");
    expect(fine.status).toBe(200);
    const taskId = await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture);
    expect(waiting.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    // An admin marks it as client data while it waits; the binding is checked again when it would apply.
    const marked = await request(boardApp(fixture, "admin"))
      .put(`/api/companies/${fixture.companyId}/agent-secret-binding-policy`)
      .send({ expectedRevision: fine.body.revision, personApprovalSecretIds: [fixture.notHeldSecretId, fixture.secretId] });
    expect(marked.status).toBe(200);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1, applied: 0 });
    expect(await cards(fixture)).toHaveLength(2);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  /** A company secret made through the board's create route, as `role` makes it, with `agentSort` when given. */
  const createSecret = (fixture: { companyId: string }, role: "admin" | "member", body: Record<string, unknown>) =>
    request(boardApp(fixture, role)).post(`/api/companies/${fixture.companyId}/secrets`)
      .send({ provider: "local_encrypted", value: "binding-policy-new-value", ...body });

  it("gives a person's card for a secret made after the install that no admin sorted, as for one that existed at the install", async () => {
    const fixture = await seed();
    const made = await createSecret(fixture, "member", { name: "late/key", key: "LATE_KEY" });
    expect(made.status).toBe(201);
    expect((await readPolicy(fixture)).unsortedSecrets).toEqual([expect.objectContaining({ id: made.body.id, name: "late/key" })]);
    const response = await propose(fixture, { secretId: made.body.id, targetAgentId: fixture.reportId, configPath: "env.LATE_KEY" });
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null, interactionId: expect.any(String) });
    expect(await cards(fixture)).toHaveLength(1);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("lists a secret of a company made after the install, made with no sort, for an admin to sort", async () => {
    const company = await companyService(db).create({ name: "Made after the install" });
    createdCompanyIds.add(company.id);
    const made = await secretService(db).create(company.id, {
      name: "vendor/key", key: "VENDOR_KEY", provider: "local_encrypted", value: "binding-policy-new-company-value",
    });
    const response = await request(boardApp({ companyId: company.id }, "admin"))
      .get(`/api/companies/${company.id}/agent-secret-binding-policy`);
    expect(response.status).toBe(200);
    expect(response.body).toMatchObject({
      mode: "automatic", personApprovalSecrets: [], unsortedSecrets: [expect.objectContaining({ id: made.id, name: "vendor/key" })],
    });
  });

  it("applies a secret a company admin sorted as fine for agents when making it, with no card", async () => {
    const fixture = await seed();
    const made = await createSecret(fixture, "admin", { name: "ready/key", key: "READY_KEY", agentSort: "fine_for_agents" });
    expect(made.status).toBe(201);
    expect((await readPolicy(fixture)).unsortedSecrets).toEqual([]);
    const response = await propose(fixture, { secretId: made.body.id, targetAgentId: fixture.reportId, configPath: "env.READY_KEY" });
    expect(response.body).toMatchObject({ status: "approved", resolvedByPolicy: "automatic", interactionId: null });
    expect(await cards(fixture)).toEqual([]);
    expect(await agentEnv(fixture.reportId)).toEqual({
      READY_KEY: expect.objectContaining({ type: "secret_ref", secretId: made.body.id }),
    });
    // The company activity says only that the policy changed.
    const [changed] = await db.select().from(activityLog).where(and(
      eq(activityLog.companyId, fixture.companyId),
      eq(activityLog.action, "company.agent_secret_binding_policy_updated"),
    ));
    expect(changed).toMatchObject({ actorType: "user", actorId: "admin-user", details: null });
  });

  it("marks a secret a company admin sorted as client data when making it, so its bindings wait for a person", async () => {
    const fixture = await seed();
    const made = await createSecret(fixture, "admin", { name: "client/key", key: "CLIENT_KEY", agentSort: "client_data" });
    expect(made.status).toBe(201);
    const policy = await readPolicy(fixture);
    expect(policy.unsortedSecrets).toEqual([]);
    expect(policy.personApprovalSecrets).toEqual([expect.objectContaining({ id: made.body.id })]);
    const response = await propose(fixture, { secretId: made.body.id, targetAgentId: fixture.reportId, configPath: "env.CLIENT_KEY" });
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, interactionId: expect.any(String) });
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  const ONEPASSWORD_ENV = [
    "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN", "PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS", "PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS",
  ] as const;
  /**
   * A 1Password field the company linked earlier, with no sort, and the create
   * route's link of the same field again. The field is already linked, so the
   * route answers with that secret before any call to 1Password; the token is
   * a string no 1Password account accepts.
   */
  async function withLinkedField(fixture: Fixture, run: (linked: {
    secretId: string; linkAgain: (role: "admin" | "member", agentSort?: string) => request.Test;
  }) => Promise<void>) {
    const saved = ONEPASSWORD_ENV.map((name) => [name, process.env[name]] as const);
    const vaultId = "v".repeat(26);
    const externalRef = `op://${vaultId}/${"i".repeat(26)}/credential`;
    process.env.PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN = "binding-policy-fixture-token";
    process.env.PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS = `${fixture.companyId}:${vaultId}`;
    process.env.PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS = "r".repeat(26);
    try {
      const vault = await request(boardApp(fixture, "admin")).post(`/api/companies/${fixture.companyId}/secret-provider-configs`)
        .send({ provider: "onepassword", displayName: "Vault", status: "ready", config: { vaultId } });
      expect(vault.status).toBe(201);
      // The rows a link writes: named and keyed from the field's ids.
      const digest = createHash("sha256").update(externalRef).digest("hex");
      const [secret] = await db.insert(companySecrets).values({
        companyId: fixture.companyId, scope: "company", provider: "onepassword", providerConfigId: vault.body.id, status: "active",
        managedMode: "external_reference", externalRef, name: externalRef, key: `op.linked.${digest.slice(0, 12)}`, latestVersion: 1,
      }).returning();
      await db.insert(companySecretVersions).values({
        secretId: secret!.id, version: 1, status: "current", valueSha256: digest, fingerprintSha256: digest,
        material: { scheme: "onepassword_reference_v1", provider: "onepassword", reference: externalRef },
      });
      await run({
        secretId: secret!.id,
        linkAgain: (role, agentSort) => request(boardApp(fixture, role)).post(`/api/companies/${fixture.companyId}/secrets`).send({
          name: "Linked again", provider: "onepassword", providerConfigId: vault.body.id, managedMode: "external_reference", externalRef,
          ...(agentSort ? { agentSort } : {}),
        }),
      });
    } finally {
      for (const [name, value] of saved) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
    }
  }
  const policyChanges = async (fixture: Fixture) => (await actions(fixture))
    .filter((action) => action === "company.agent_secret_binding_policy_updated").length;

  it("sorts a 1Password field linked again only when no admin has sorted it yet, and changes nothing when the same sort is sent again", async () => {
    const fixture = await seed();
    await withLinkedField(fixture, async ({ secretId, linkAgain }) => {
      // A link made again with no sort, and one whose sort a member sends, leave it unsorted.
      expect((await linkAgain("admin")).body).toMatchObject({ id: secretId });
      expect((await linkAgain("member", "fine_for_agents")).status).toBe(403);
      expect((await readPolicy(fixture)).unsortedSecrets).toEqual([expect.objectContaining({ id: secretId })]);

      const sorted = await linkAgain("admin", "fine_for_agents");
      expect(sorted.status).toBe(201);
      expect(sorted.body).toMatchObject({ id: secretId });
      const policy = await readPolicy(fixture);
      expect(policy).toMatchObject({ unsortedSecrets: [], personApprovalSecrets: [] });
      expect(await policyChanges(fixture)).toBe(1);

      const again = await linkAgain("admin", "fine_for_agents");
      expect(again.status).toBe(201);
      expect(again.body).toMatchObject({ id: secretId });
      expect(await readPolicy(fixture)).toEqual(policy);
      expect(await policyChanges(fixture)).toBe(1);

      // Sorted is not enough for a 1Password field: this company has no 1Password connection that gives it to the two
      // agents, so a person decides (onepassword-read-check.integration.test.ts has one that is applied).
      const asked = await propose(fixture, { secretId, targetAgentId: fixture.reportId, configPath: "env.LINKED_KEY" });
      expect(asked.body).toMatchObject({ status: "pending", resolvedByPolicy: null, interactionId: expect.any(String) });
      expect(await agentEnv(fixture.reportId)).toEqual({});
    });
  });

  it("refuses a sort that differs from the one a linked field has (409), saying where an admin changes it, and never takes off a client-data mark", async () => {
    const fixture = await seed();
    await withLinkedField(fixture, async ({ secretId, linkAgain }) => {
      expect((await linkAgain("admin", "client_data")).status).toBe(201);
      const marked = await readPolicy(fixture);
      expect(marked).toMatchObject({ unsortedSecrets: [], personApprovalSecrets: [expect.objectContaining({ id: secretId })] });

      const refused = await linkAgain("admin", "fine_for_agents");
      expect(refused.status).toBe(409);
      expect(refused.body).toMatchObject({
        error: expect.stringContaining("Settings, Secrets, Requests"),
        details: { code: "secret_already_sorted", secretId, sortedAs: "client_data" },
      });
      expect(await readPolicy(fixture)).toEqual(marked);
      expect(await policyChanges(fixture)).toBe(1);
      const asked = await propose(fixture, { secretId, targetAgentId: fixture.reportId, configPath: "env.LINKED_KEY" });
      expect(asked.body).toMatchObject({ status: "pending", resolvedByPolicy: null, interactionId: expect.any(String) });
      expect(await agentEnv(fixture.reportId)).toEqual({});

      // An admin takes the mark off in the policy: it is then fine for agents, and a link does not mark it again.
      const unmarked = await request(boardApp(fixture, "admin")).put(`/api/companies/${fixture.companyId}/agent-secret-binding-policy`)
        .send({ expectedRevision: marked.revision, personApprovalSecretIds: [] });
      expect(unmarked.status).toBe(200);
      const other = await linkAgain("admin", "client_data");
      expect(other.status).toBe(409);
      expect(other.body.details).toMatchObject({ code: "secret_already_sorted", sortedAs: "fine_for_agents" });
      expect(await readPolicy(fixture)).toMatchObject({ unsortedSecrets: [], personApprovalSecrets: [] });
    });
  });

  it("keeps the first of two different sorts sent at once for the same linked field, and refuses the other", async () => {
    const fixture = await seed();
    await withLinkedField(fixture, async ({ secretId, linkAgain }) => {
      // Both requests stop at the company's policy lock, which this transaction holds, before either sorts.
      const holderPid = Promise.withResolvers<number>();
      const releaseHolder = Promise.withResolvers<void>();
      const holder = db.transaction(async (tx) => {
        await tx.execute(sql`SELECT pg_advisory_xact_lock(hashtext('agent_secret_binding_policy'), hashtext(${fixture.companyId}))`);
        const [backend] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        holderPid.resolve(backend!.pid);
        await releaseHolder.promise;
      });
      const sorts = ["fine_for_agents", "client_data"] as const;
      const replies = Promise.all(sorts.map((sort) => linkAgain("admin", sort).then((reply) => reply)));
      try {
        await blockedBy(await holderPid.promise, 2);
      } finally {
        releaseHolder.resolve();
        await holder;
      }
      const statuses = (await replies).map((reply) => reply.status);
      expect([...statuses].sort()).toEqual([201, 409]);
      const kept = sorts[statuses.indexOf(201)];
      const policy = await readPolicy(fixture);
      expect(policy.unsortedSecrets).toEqual([]);
      expect(policy.personApprovalSecrets.map((secret) => secret.id)).toEqual(kept === "client_data" ? [secretId] : []);
      expect(await policyChanges(fixture)).toBe(1);
    });
  });

  it("leaves a secret imported from a provider vault unsorted, for an admin to sort", async () => {
    const fixture = await seed();
    const vault = await request(boardApp(fixture, "admin")).post(`/api/companies/${fixture.companyId}/secret-provider-configs`)
      .send({ provider: "aws_secrets_manager", displayName: "AWS", status: "ready", config: { region: "us-east-1" } });
    expect(vault.status).toBe(201);
    // Linking an AWS reference stores the reference only; nothing is read from AWS.
    const imported = await request(boardApp(fixture, "admin")).post(`/api/companies/${fixture.companyId}/secrets/remote-import`).send({
      providerConfigId: vault.body.id,
      secrets: [{ externalRef: "arn:aws:secretsmanager:us-east-1:123456789012:secret:imported-key", name: "imported/key", key: "IMPORTED_KEY" }],
    });
    expect(imported.status).toBe(200);
    const [row] = await db.select().from(companySecrets).where(and(
      eq(companySecrets.companyId, fixture.companyId), eq(companySecrets.name, "imported/key"),
    ));
    expect((await readPolicy(fixture)).unsortedSecrets).toEqual([expect.objectContaining({ id: row!.id })]);
    const asked = await propose(fixture, { secretId: row!.id, targetAgentId: fixture.reportId, configPath: "env.IMPORTED_KEY" });
    expect(asked.body).toMatchObject({ status: "pending", resolvedByPolicy: null, interactionId: expect.any(String) });
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("refuses a sort sent by a member who is not a company admin (403), and creates nothing", async () => {
    const fixture = await seed();
    const before = await db.select({ id: companySecrets.id }).from(companySecrets).where(eq(companySecrets.companyId, fixture.companyId));
    const made = await createSecret(fixture, "member", { name: "member/key", key: "MEMBER_KEY", agentSort: "fine_for_agents" });
    expect(made.status).toBe(403);
    expect(await db.select({ id: companySecrets.id }).from(companySecrets).where(eq(companySecrets.companyId, fixture.companyId)))
      .toEqual(before);
  });

  it("binds nothing for a new secret no admin sorted when a proposer that does not hold it asks for an idle report, and a later mark binds nothing either", async () => {
    const fixture = await seed();
    // A new company secret, made with no sort; the lead holds no binding of it, and the report is idle.
    const made = await createSecret(fixture, "member", { name: "new/shared-key", key: "NEW_SHARED_KEY" });
    expect(made.status).toBe(201);
    const response = await propose(fixture, {
      secretId: made.body.id, targetAgentId: fixture.reportId, configPath: "env.NEW_SHARED_KEY",
    });
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ status: "pending", resolvedByPolicy: null, waitsFor: null });
    const reportBindings = () => db.select().from(companySecretBindings).where(and(
      eq(companySecretBindings.companyId, fixture.companyId),
      eq(companySecretBindings.targetId, fixture.reportId),
    ));
    expect(await agentEnv(fixture.reportId)).toEqual({});
    expect(await reportBindings()).toEqual([]);

    // An admin then marks it as client data: still nothing is bound, and the request still waits for a person.
    const read = await readPolicy(fixture);
    const marked = await request(boardApp(fixture, "admin")).put(`/api/companies/${fixture.companyId}/agent-secret-binding-policy`)
      .send({ expectedRevision: read.revision, personApprovalSecretIds: [made.body.id] });
    expect(marked.status).toBe(200);
    expect(await agentEnv(fixture.reportId)).toEqual({});
    expect(await reportBindings()).toEqual([]);
    expect(await db.select().from(companySecretProposals).where(eq(companySecretProposals.id, response.body.id)))
      .toMatchObject([{ status: "pending", resolvedByPolicy: null }]);
  });

  it("lets only a company admin sort a secret: a member gets 403 and the secret stays unsorted", async () => {
    const fixture = await seed();
    await existedAtInstall(fixture, fixture.notHeldSecretId);
    const read = await readPolicy(fixture);
    const byMember = await sortSecret(fixture, "member", read.revision, fixture.notHeldSecretId, "fine_for_agents");
    expect(byMember.status).toBe(403);
    expect((await readPolicy(fixture)).unsortedSecrets).toEqual([expect.objectContaining({ id: fixture.notHeldSecretId })]);
    const byAdmin = await sortSecret(fixture, "admin", read.revision, fixture.notHeldSecretId, "fine_for_agents");
    expect(byAdmin.status).toBe(200);
    expect(byAdmin.body.unsortedSecrets).toEqual([]);
  });

  it("refuses a sort saved from a view read before another admin's sort (409), and changes nothing", async () => {
    const fixture = await seed();
    await existedAtInstall(fixture, fixture.notHeldSecretId);
    await existedAtInstall(fixture, fixture.secretId);
    const read = await readPolicy(fixture);
    const first = await sortSecret(fixture, "admin", read.revision, fixture.secretId, "fine_for_agents");
    expect(first.status).toBe(200);
    const stale = await sortSecret(fixture, "admin", read.revision, fixture.notHeldSecretId, "client_data");
    expect(stale.status).toBe(409);
    expect(await readPolicy(fixture)).toMatchObject({
      revision: first.body.revision,
      unsortedSecrets: [expect.objectContaining({ id: fixture.notHeldSecretId })],
      personApprovalSecrets: [],
    });
    // A secret that is not waiting to be sorted (sorted already) is refused, not sorted again.
    const again = await sortSecret(fixture, "admin", first.body.revision, fixture.secretId, "client_data");
    expect(again.status).toBe(422);
  });

  it("applies a waiting named binding at the named version after an unrelated alias is added and the configuration is saved again", async () => {
    const fixture = await seed();
    await pinOwnBinding(fixture, 1);
    await secretService(db).rotate(fixture.secretId, { value: "binding-policy-second-value" });
    const taskId = await keepConversation(fixture, fixture.reportId);
    const waiting = await proposeOwn(fixture);
    expect(waiting.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    const rowsBefore = await leadBindingIds(fixture);

    // A person adds an unrelated alias to the lead, then saves its configuration again unchanged.
    await saveLeadConfig(fixture, {
      ...(await leadConfig(fixture)),
      "access.vendor_key": { type: "secret_ref", secretId: fixture.notHeldSecretId, version: "latest" },
    });
    await saveLeadConfig(fixture, await leadConfig(fixture));
    // Each save replaced the lead's binding rows: none of the rows the request saw is left.
    expect((await leadBindingIds(fixture)).filter((id) => rowsBefore.includes(id))).toEqual([]);

    await db.update(issues).set({ status: "done" }).where(eq(issues.id, taskId));
    expect(await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId)).toMatchObject({ applied: 1, card: 0 });
    expect(await agentEnv(fixture.reportId)).toEqual({
      DEPLOY_TOKEN: expect.objectContaining({ type: "secret_ref", secretId: fixture.secretId, version: 1 }),
    });
    expect(await cards(fixture)).toEqual([]);
  });

  it("gives a waiting named binding a person's card when its source changes to another version or another secret", async () => {
    const fixture = await seed();
    const service = createSecretProposalsService(db);
    await pinOwnBinding(fixture, 1);
    await secretService(db).rotate(fixture.secretId, { value: "binding-policy-second-value" });

    // The named binding moves to version 2 while the request waits.
    const firstTask = await keepConversation(fixture, fixture.reportId);
    const versionMoved = await proposeOwn(fixture);
    expect(versionMoved.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    await pinOwnBinding(fixture, 2);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, firstTask));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1, applied: 0 });

    // The named path is saved with another secret while the next request waits.
    const secondTask = await keepConversation(fixture, fixture.reportId);
    const secretMoved = await proposeOwn(fixture, { configPath: "env.DEPLOY_TOKEN_AGAIN" });
    expect(secretMoved.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    await saveLeadConfig(fixture, {
      ...(await leadConfig(fixture)),
      [OWN_SOURCE]: { type: "secret_ref", secretId: fixture.notHeldSecretId, version: "latest" },
    });
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, secondTask));
    expect(await service.settleWaitingBindings(fixture.companyId)).toMatchObject({ card: 1, applied: 0 });

    expect((await proposalsOf(fixture)).map((row) => row.waitsFor)).toEqual([null, null]);
    expect(await cards(fixture)).toHaveLength(2);
    expect(await agentEnv(fixture.reportId)).toEqual({});
  });

  it("classifies every secret ID and credential reference column in the migrated database", async () => {
    const columns = await db.execute<{ name: string }>(sql`
      select table_name || '.' || column_name as name
      from information_schema.columns
      where table_schema = 'public'
        and column_name ~ '(^|_)(secret_ids?|credential(_secret)?_refs)$'
      union
      select t.relname || '.' || a.attname as name
      from pg_constraint c
      join pg_class t on t.oid = c.conrelid
      join pg_attribute a on a.attrelid = c.conrelid and a.attnum = any(c.conkey)
      where c.contype = 'f' and c.confrelid = 'public.company_secrets'::regclass
    `);
    expect(columns.map(({ name }) => name).sort()).toEqual(
      secretReferenceColumns.map(({ column }) => `${getTableName(column.table)}.${column.name}`).sort(),
    );
  });

  const lowTrust = (fixture: Fixture) => ({
    trustPreset: "low_trust_review",
    authorizationPolicy: { trustBoundary: { mode: "low_trust_review", rootIssueId: fixture.issueId } },
  });

  async function waitingReport(fixture: Fixture) {
    const busy = await keepConversation(fixture, fixture.reportId);
    const proposal = await proposeOwn(fixture);
    expect(proposal.status).toBe(201);
    expect(proposal.body).toMatchObject({ status: "pending", waitsFor: "target_conversations" });
    return busy;
  }

  async function settleReport(fixture: Fixture, busy: string, bound: string[] = []) {
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, busy));
    await createSecretProposalsService(db).settleWaitingBindings(fixture.companyId);
    expect(Object.keys(await agentEnv(fixture.reportId))).toEqual(bound);
    expect(await cards(fixture)).toHaveLength(0);
    return (await proposalsOf(fixture))[0];
  }

  it.each([
    "terminated proposer", "paused proposer", "low-trust proposer", "removed manager",
    "terminated target", "paused target", "low-trust target", "departed member", "viewer",
    "paused company", "archived company",
  ])("rechecks a waiting binding before applying: %s", async (change) => {
    const f = await seed();
    if (change === "removed manager") {
      await db.update(agents).set({ reportsTo: f.leadId }).where(eq(agents.id, f.peerId));
      await db.update(agents).set({ reportsTo: f.peerId }).where(eq(agents.id, f.reportId));
    }
    const busy = await waitingReport(f);
    if (change === "departed member" || change === "viewer") {
      await db.update(companyMemberships).set(change === "viewer" ? { membershipRole: "viewer" } : { status: "inactive" })
        .where(eq(companyMemberships.principalId, f.responsibleUserId));
    } else if (change.endsWith("company")) {
      await db.update(companies).set({ status: change.split(" ")[0] }).where(eq(companies.id, f.companyId));
    } else {
      const id = change === "removed manager" ? f.peerId : change.endsWith("target") ? f.reportId : f.leadId;
      await db.update(agents).set(change.startsWith("low-trust")
        ? { permissions: lowTrust(f) }
        : { status: change.startsWith("paused") ? "paused" : "terminated" }).where(eq(agents.id, id));
    }
    expect(await settleReport(f, busy)).toMatchObject({
      status: "rejected", waitsFor: null, resolutionReason: expect.any(String), resolvedByPolicy: null,
    });
  });

  it.each(["issue", "project"])("uses the run's current %s trust at request and again at settlement", async (source) => {
    const f = await seed();
    const busy = await waitingReport(f);
    if (source === "project") {
      const [project] = await db.insert(projects).values({
        companyId: f.companyId, name: "Reviews", executionWorkspacePolicy: lowTrust(f),
      }).returning();
      await db.update(issues).set({ projectId: project!.id }).where(eq(issues.id, f.issueId));
    } else {
      await db.update(issues).set({ executionPolicy: lowTrust(f) }).where(eq(issues.id, f.issueId));
    }
    const second = await proposeOwn(f, { configPath: "env.SECOND" });
    expect.soft(second.status).toBe(403);
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    expect(await settleReport(f, busy)).toMatchObject({ status: "rejected" });
    expect(await proposalsOf(f)).toHaveLength(1);
  });

  it("waits for a concurrent main-agent choice before deciding who approves", async () => {
    const f = await seed();
    let pending!: Promise<request.Response>;
    await db.transaction(async (tx) => {
      const [backend] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, f.reportId)).for("update");
      await tx.insert(userCompanyPreferences).values({
        companyId: f.companyId, userId: f.responsibleUserId, primaryAgentId: f.reportId, primaryAgentInitialized: true,
      });
      pending = proposeOwn(f).then((result) => result);
      await blockedBy(backend!.pid);
    });
    expect(await pending).toMatchObject({ status: 201, body: { status: "pending", waitsFor: null } });
    expect(await cards(f)).toHaveLength(1);
    expect(await agentEnv(f.reportId)).toEqual({});
  });

  it("refuses a proposal from a viewer's run", async () => {
    const f = await seed();
    await db.update(companyMemberships).set({ membershipRole: "viewer" })
      .where(eq(companyMemberships.principalId, f.responsibleUserId));
    expect((await proposeOwn(f)).status).toBe(403);
    expect(await proposalsOf(f)).toHaveLength(0);
    expect(await agentEnv(f.reportId)).toEqual({});
  });

  it("leaves a Slack registration credential with a person, including when registered during a wait", async () => {
    const f = await seed();
    const busy = await waitingReport(f);
    const [app] = await db.insert(toolApplications).values({ companyId: f.companyId, name: "Slack", type: "chat" }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: f.companyId, applicationId: app!.id, name: "Slack", uid: randomUUID(),
      transport: "chat_sdk", connectionPurpose: "channel", authKind: "api_key", enabled: true, status: "active",
    }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({
      companyId: f.companyId, connectionId: connection!.id, provider: "slack", publicId: randomUUID(), assignedAgentId: f.leadId,
    }).returning();
    await db.insert(chatSlackRegistrations).values({
      endpointId: endpoint!.id, companyId: f.companyId, requestId: randomUUID(), status: "credentials_saved",
      manifest: {}, manifestHash: "test", callbackUri: "https://example.test/callback", createdByUserId: f.responsibleUserId,
      secretIds: { clientSecret: f.secretId, botToken: f.notHeldSecretId },
    });
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, busy));
    await createSecretProposalsService(db).settleWaitingBindings(f.companyId);
    const next = await propose(f, { secretId: f.notHeldSecretId, targetAgentId: f.reportId, configPath: "env.VENDOR_KEY" });
    expect(next.body).toMatchObject({ status: "pending", waitsFor: null });
    expect(await cards(f)).toHaveLength(2);
    expect(await agentEnv(f.reportId)).toEqual({});
  });

  it("keeps a busy target's card actionable when a plug-in tries to accept it", async () => {
    const { buildHostServices } = await import("../services/plugin-host-services.js");
    const { createPluginEventBus } = await import("../services/plugin-event-bus.js");
    const f = await seed();
    const busy = await waitingReport(f);
    await db.update(companies).set({ agentSecretBindingPolicy: "approval" }).where(eq(companies.id, f.companyId));
    await createSecretProposalsService(db).settleWaitingBindings(f.companyId);
    const [card] = await cards(f);
    const host = buildHostServices(db, randomUUID(), "paperclip.gateway", createPluginEventBus());
    try {
      await expect(host.issues.respondInteraction({
        issueId: f.issueId, interactionId: card!.id, companyId: f.companyId, action: "accept", actorUserId: f.responsibleUserId,
      })).rejects.toMatchObject({ status: 409, details: { code: "secret_binding_target_busy" } });
    } finally {
      host.dispose();
    }
    expect((await cards(f))[0]!.status).toBe("pending");
    expect((await proposalsOf(f))[0]!.status).toBe("pending");
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, busy));
    expect((await acceptCard(f, card!.id)).status).toBe(200);
    expect((await proposalsOf(f))[0]!.status).toBe("approved");
  });

  it.each(["done", "cancelled"])("expires a waiting binding on a %s task instead of applying it or creating a card", async (status) => {
    for (const mode of ["automatic", "approval"] as const) {
      const f = await seed();
      const busy = await waitingReport(f);
      await db.update(companies).set({ agentSecretBindingPolicy: mode }).where(eq(companies.id, f.companyId));
      await db.update(issues).set({ status, executionRunId: null }).where(eq(issues.id, f.issueId));
      expect(await settleReport(f, busy)).toMatchObject({
        status: "expired", waitsFor: null, resolutionReason: "Issue closed before the secret proposal was resolved",
      });
    }
  });

  /** The task routes, called by the lead's run. */
  function runThreadApp(f: Fixture) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "agent", agentId: f.leadId, companyId: f.companyId, runId: f.runId, source: "agent_jwt",
        keyScope: { kind: "standard" }, onBehalfOfUserId: f.responsibleUserId,
        onBehalfOfMemberships: [{ companyId: f.companyId, status: "active", membershipRole: "member" }],
      };
      next();
    });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(path.join(secretsTmpDir, "storage")))));
    app.use(errorHandler);
    return app;
  }
  /** The lead's run leaves its own task as `own` says and checks out a second one, each through the task routes. */
  async function switchTask(f: Fixture, own: "finished" | "given back" | "kept") {
    await db.update(issues).set({ assigneeAgentId: f.leadId, checkoutRunId: f.runId }).where(eq(issues.id, f.issueId));
    const app = runThreadApp(f);
    if (own === "finished") {
      expect((await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "done", comment: "Done." })).status).toBe(200);
    } else if (own === "given back") {
      expect((await request(app).post(`/api/issues/${f.issueId}/release`).send({})).status).toBe(200);
    }
    const second = randomUUID();
    await db.insert(issues).values({
      id: second, companyId: f.companyId, title: "Second task", identifier: `B2-${second.slice(0, 6)}`, status: "todo",
      assigneeAgentId: f.leadId, responsibleUserId: f.responsibleUserId,
    });
    expect((await request(app).post(`/api/issues/${second}/checkout`)
      .send({ agentId: f.leadId, expectedStatuses: ["todo"] })).status).toBe(200);
    return second;
  }

  it.each((["automatic", "approval"] as const).flatMap((mode) =>
    (["finished", "given back", "kept, and changed last", "kept, and changed first"] as const).map((own) => [mode, own] as const)),
  )("takes a request from a run that switched tasks (%s; its own task is %s) and makes it on the task it checked out", async (mode, own) => {
    const f = await seed();
    await db.update(companies).set({ agentSecretBindingPolicy: mode }).where(eq(companies.id, f.companyId));
    const second = await switchTask(f, own.startsWith("kept") ? "kept" : own as "finished" | "given back");
    // Each write makes a new version of the row, so the two cases return the rows in different orders.
    if (own.startsWith("kept")) {
      await db.update(issues).set({ updatedAt: new Date() }).where(eq(issues.id, own.endsWith("last") ? f.issueId : second));
    }
    const asked = await proposeOwn(f);
    expect(asked).toMatchObject({ status: 201, body: { originIssueId: second } });
    const onSecond = await cards({ ...f, issueId: second });
    if (mode === "automatic") {
      expect(asked.body).toMatchObject({ status: "approved", resolvedByPolicy: "automatic" });
      expect(onSecond).toHaveLength(0);
      expect(Object.keys(await agentEnv(f.reportId))).toEqual(["DEPLOY_TOKEN"]);
    } else {
      expect(asked.body).toMatchObject({ status: "pending", waitsFor: null });
      expect(onSecond).toHaveLength(1);
      expect(await agentEnv(f.reportId)).toEqual({});
    }
    expect(await cards(f)).toHaveLength(0);
  });

  it.each(["its own", "the second", "a third"])("refuses a request while one of the tasks a run holds, %s, has low trust", async (which) => {
    const f = await seed();
    const third = await switchTask(f, "kept"), second = await switchTask(f, "kept");
    expect((await proposeOwn(f, { configPath: "env.BEFORE" })).body).toMatchObject({ originIssueId: second, status: "approved" });
    await db.delete(companySecretProposals).where(eq(companySecretProposals.companyId, f.companyId));
    await db.update(agents).set({ adapterConfig: {} }).where(eq(agents.id, f.reportId));
    await db.update(issues).set({ executionPolicy: lowTrust(f) })
      .where(eq(issues.id, which === "its own" ? f.issueId : which === "the second" ? second : third));
    expect((await proposeOwn(f)).status).toBe(403);
    expect(await proposalsOf(f)).toHaveLength(0);
    expect(await agentEnv(f.reportId)).toEqual({});
  });

  it("applies a waiting binding of a second task after the run has ended and holds no task any more", async () => {
    const f = await seed();
    const second = await switchTask(f, "finished");
    const busy = await waitingReport(f);
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, second));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    expect(await settleReport(f, busy, ["DEPLOY_TOKEN"])).toMatchObject({ status: "approved", resolvedByPolicy: "automatic", originIssueId: second });
  });

  it.each(["finished", "deleted", "given low trust"])("does not apply a waiting binding once the second task it was made on is %s, though the run's own task is open", async (change) => {
    const f = await seed();
    const second = await switchTask(f, "kept");
    const busy = await waitingReport(f);
    if (change === "finished") {
      await db.update(issues).set({ status: "done", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, second));
    } else if (change === "deleted") {
      await db.delete(issues).where(eq(issues.id, second));
    } else {
      await db.update(issues).set({ executionPolicy: lowTrust(f) }).where(eq(issues.id, second));
    }
    expect(await settleReport(f, busy)).toMatchObject({ status: change === "given low trust" ? "rejected" : "expired", resolvedByPolicy: null });
  });

  it.each((["given back", "kept"] as const).flatMap((own) => (["cancelled", "done"] as const).map((end) => [own, end] as const)))(
    "ends a waiting binding when a person closes the task it was made on, and binds nothing once the task is opened again (the run's task is %s; closed as %s)",
    async (own, end) => {
      const f = await seed();
      if (own === "given back") {
        await db.update(issues).set({ assigneeAgentId: f.leadId, checkoutRunId: f.runId }).where(eq(issues.id, f.issueId));
        expect((await request(runThreadApp(f)).post(`/api/issues/${f.issueId}/release`).send({})).status).toBe(200);
      }
      const busy = await waitingReport(f);
      expect((await proposalsOf(f))[0]).toMatchObject({
        status: "pending", waitsFor: "target_conversations", originIssueId: own === "kept" ? f.issueId : null, requestedOnIssueId: f.issueId,
      });
      const person = threadApp(f);
      expect((await request(person).patch(`/api/issues/${f.issueId}`).send({ status: end })).status).toBe(200);
      // Opened again as backlog, which wakes no agent.
      expect((await request(person).patch(`/api/issues/${f.issueId}`).send({ status: "backlog" })).status).toBe(200);
      expect(await settleReport(f, busy)).toMatchObject({
        status: "expired", waitsFor: null, resolutionReason: "Issue closed before the secret proposal was resolved",
      });
      expect(await cards(f)).toHaveLength(0);
    },
  );

  it.each(["before it asks", "while the request waits"])("leaves the decision with a person when the run's own task, of low trust by then, was deleted %s", async (when) => {
    const f = await seed();
    const second = await switchTask(f, "kept");
    const deleteOwn = async () => {
      await db.update(issues).set({ executionPolicy: lowTrust(f) }).where(eq(issues.id, f.issueId));
      expect((await request(threadApp(f)).delete(`/api/issues/${f.issueId}`)).status).toBe(200);
    };
    if (when === "before it asks") {
      await deleteOwn();
      expect(await proposeOwn(f)).toMatchObject({ status: 201, body: { status: "pending", waitsFor: null, originIssueId: second } });
    } else {
      const busy = await waitingReport(f);
      await deleteOwn();
      expect(await settleReport(f, busy)).toMatchObject({ status: "pending", waitsFor: null, resolvedByPolicy: null });
    }
    expect(await agentEnv(f.reportId)).toEqual({});
    expect(await cards({ ...f, issueId: second })).toHaveLength(1);
  });

  /** Another member writes on the task while the lead's run is live, and the run takes the message up: it works for that person from then on. */
  async function anotherPersonSteers(f: Fixture) {
    const { acceptSteeredIdentity, reserveSteeredIdentity } = await import("../services/run-identity.js");
    const userId = `second-${f.companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Second", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member",
    });
    const [comment] = await db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: userId, body: "Please also look at the logs.",
    }).returning();
    const reserved = await reserveSteeredIdentity(db, { companyId: f.companyId, runId: f.runId, messageId: comment!.id, issueId: f.issueId });
    await db.transaction((tx) => acceptSteeredIdentity(tx, reserved!));
    const [run] = await db.select({ userId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run!.userId).toBe(userId);
    return userId;
  }

  it.each([
    ["the person who asked leaves", true, "rejected"],
    ["the other person leaves", true, "approved"],
    ["the other person leaves, and nobody stood behind the request", false, "approved"],
  ] as const)("checks a waiting binding by the person who asked, though another person writes to the run meanwhile: %s", async (leaves, hasPerson, status) => {
    const f = await seed();
    const { initializeRunIdentity } = await import("../services/run-identity.js");
    const asker = hasPerson ? f.responsibleUserId : null;
    if (!asker) await db.update(heartbeatRuns).set({ responsibleUserId: null }).where(eq(heartbeatRuns.id, f.runId));
    await initializeRunIdentity(db, { companyId: f.companyId, runId: f.runId, responsibleUserId: asker, issueId: f.issueId, cause: "wake" });
    const busy = await waitingReport({ ...f, responsibleUserId: asker as string });
    const other = await anotherPersonSteers(f);
    await db.update(companyMemberships).set({ status: "inactive" })
      .where(eq(companyMemberships.principalId, leaves === "the person who asked leaves" ? f.responsibleUserId : other));
    expect(await settleReport(f, busy, status === "approved" ? ["DEPLOY_TOKEN"] : []))
      .toMatchObject({ status, resolvedByPolicy: status === "approved" ? "automatic" : null });
  });

  it("shows neither the saved person nor the saved task of a request in the answers to agents and members", async () => {
    const f = await seed();
    await waitingReport(f);
    const answers = [
      await request(agentApp(f)).get("/api/agents/me/secret-proposals"),
      await request(boardApp(f, "admin")).get(`/api/companies/${f.companyId}/secret-proposals`),
    ];
    for (const answer of answers) {
      expect(answer.status).toBe(200);
      expect(JSON.stringify(answer.body)).not.toMatch(/requestedForUserId|requestedOnIssueId/);
    }
  });

  it("leaves every row it did not create, on a shared test database too", async () => {
    expect(await db.select({ id: companies.id }).from(companies).where(eq(companies.id, bystander.companyId))).toHaveLength(1);
    expect(await db.select({ id: agents.id }).from(agents).where(eq(agents.id, bystander.agentId))).toHaveLength(1);
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, bystander.runId))).toHaveLength(1);
    expect(await db.select({ id: issues.id }).from(issues).where(eq(issues.id, bystander.issueId))).toHaveLength(1);
    expect(await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.companyId, bystander.companyId))).toHaveLength(1);
    expect(await db.select({ id: agentTaskSessions.id }).from(agentTaskSessions).where(eq(agentTaskSessions.companyId, bystander.companyId))).toHaveLength(1);
    expect(await db.select({ id: activityLog.id }).from(activityLog).where(eq(activityLog.companyId, bystander.companyId))).toHaveLength(1);
    expect(await db.select({ id: companySecrets.id }).from(companySecrets).where(eq(companySecrets.id, bystander.secretId))).toHaveLength(1);
    expect(await db.select({ id: companySecretProposals.id }).from(companySecretProposals)
      .where(eq(companySecretProposals.companyId, bystander.companyId))).toHaveLength(1);
  });
});
