import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agentRuntimeState,
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  companySkills,
  costEvents,
  createDb,
  documentRevisions,
  documents,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueDocuments,
  issueWorkProducts,
  issues,
  principalPermissionGrants,
  projects,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { errorHandler } from "../middleware/index.js";
import { companyRoutes } from "../routes/companies.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { documentService } from "../services/documents.js";
import { LOW_TRUST_QUARANTINED_BODY } from "../services/source-trust.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl(
  "PAPERCLIP_LOW_TRUST_EXPORT_PLUGIN_TEST_DATABASE_URL",
);
const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres =
  externalTestDatabaseUrl || embeddedPostgresSupport.supported
    ? describe
    : describe.skip;

if (!externalTestDatabaseUrl && !embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres low-trust export/plugin tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

const QUARANTINE_PROBE = "QUARANTINE-PROBE-EXPORT-PLUGIN-9";
const PLAIN_PROBE = "PLAIN-CONTROL-COMMENT-9";
const QUARANTINE_DOC_TITLE = "QUARANTINE-PROBE-DOC-TITLE-9";
const QUARANTINE_DOC_BODY = "QUARANTINE-PROBE-DOC-BODY-9";
const TRUSTED_DOC_TITLE = "PLAIN-CONTROL-DOC-TITLE-9";
const TRUSTED_DOC_BODY = "PLAIN-CONTROL-DOC-BODY-9";

type Db = ReturnType<typeof createDb>;
type Fixture = Awaited<ReturnType<typeof seedFixture>>;

function createEventBusStub() {
  return {
    forPlugin() {
      return {
        emit: () => {},
        subscribe: () => {},
        clear: () => {},
      };
    },
  } as any;
}

function isHeartbeatCleanupFkError(error: unknown) {
  const message =
    error instanceof Error
      ? `${error.message} ${String(error.cause ?? "")}`
      : String(error);
  return (
    message.includes("heartbeat_run_events_run_id_heartbeat_runs_id_fk") ||
    message.includes("activity_log_run_id_heartbeat_runs_id_fk") ||
    message.includes(
      "heartbeat_runs_wakeup_request_id_agent_wakeup_requests_id_fk",
    )
  );
}

async function deleteHeartbeatRunsAndWakeupsAfterActivityLogDrains(db: Db) {
  for (let attempt = 0; attempt < 10; attempt += 1) {
    await db.delete(heartbeatRunEvents);
    await db.delete(activityLog);
    try {
      await db.delete(heartbeatRunEvents);
      await db.delete(costEvents);
      await db.delete(heartbeatRuns);
      await db.delete(agentWakeupRequests);
      return;
    } catch (error) {
      if (!isHeartbeatCleanupFkError(error) || attempt === 9) {
        throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }
}

async function deleteCompanySkillsAfterLateHeartbeatWritesDrain(db: Db) {
  let lastError: unknown = null;
  for (let attempt = 0; attempt < 10; attempt += 1) {
    await db.delete(companySkills);
    try {
      await db.delete(companies);
      return;
    } catch (error) {
      lastError = error;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }
  throw lastError;
}

function agentActor(
  fixture: Fixture,
  agentId: string,
  runId: string,
): Express.Request["actor"] {
  return {
    type: "agent",
    agentId,
    companyId: fixture.company.id,
    runId,
    source: "agent_jwt",
  };
}

function boardActor(fixture: Fixture): Express.Request["actor"] {
  return {
    type: "board",
    userId: "board-user",
    companyIds: [fixture.company.id],
    memberships: [
      {
        companyId: fixture.company.id,
        membershipRole: "operator",
        status: "active",
      },
    ],
    isInstanceAdmin: true,
    source: "local_implicit",
  };
}

function createApp(db: Db, actor: Express.Request["actor"]) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = actor;
    next();
  });
  app.use("/api", issueRoutes(db, {} as any));
  app.use("/api/companies", companyRoutes(db));
  app.use(errorHandler);
  return app;
}

async function seedFixture(db: Db) {
  const nonce = randomUUID().slice(0, 8);
  const [company] = await db
    .insert(companies)
    .values({
      name: `Quarantine export plugin ${nonce}`,
      issuePrefix: uniqueIssuePrefix("QE"),
      defaultResponsibleUserId: "board-user",
    })
    .returning();
  await db
    .insert(authUsers)
    .values({
      id: "board-user",
      name: "Owner",
      email: "owner@example.test",
      createdAt: new Date(),
      updatedAt: new Date(),
    })
    .onConflictDoNothing();
  await db.insert(companyMemberships).values({
    companyId: company!.id,
    principalType: "user",
    principalId: "board-user",
    membershipRole: "owner",
    status: "active",
  });
  const [project] = await db
    .insert(projects)
    .values({
      companyId: company!.id,
      name: `Quarantine export project ${nonce}`,
      status: "in_progress",
    })
    .returning();
  const [issue] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: project!.id,
      title: "Quarantine export plugin target",
      status: "in_progress",
      priority: "medium",
      responsibleUserId: "board-user",
    })
    .returning();

  const trustBoundary = {
    mode: LOW_TRUST_REVIEW_PRESET,
    companyId: company!.id,
    projectIds: [project!.id],
    rootIssueId: issue!.id,
    issueIds: [issue!.id],
    allowedAgentIds: [],
  };
  const [lowTrust] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "Low Trust Reviewer",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        authorizationPolicy: { trustBoundary },
      },
    })
    .returning();
  const [ceo] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "Standard CEO",
      role: "ceo",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    })
    .returning();

  const executionPolicy = {
    authorizationPolicy: { trustBoundary },
  };
  const [lowTrustRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: lowTrust!.id,
      status: "running",
      contextSnapshot: {
        issueId: issue!.id,
        executionPolicy,
      },
    })
    .returning();
  const [ceoRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: ceo!.id,
      status: "running",
      contextSnapshot: { issueId: issue!.id },
    })
    .returning();
  await db
    .update(issues)
    .set({
      assigneeAgentId: lowTrust!.id,
      checkoutRunId: lowTrustRun!.id,
      executionRunId: lowTrustRun!.id,
    })
    .where(eq(issues.id, issue!.id));

  return {
    company: company!,
    project: project!,
    issue: { ...issue!, assigneeAgentId: lowTrust!.id },
    agents: { lowTrust: lowTrust!, ceo: ceo! },
    runs: { lowTrust: lowTrustRun!, ceo: ceoRun! },
  };
}

async function seedComments(db: Db) {
  const fixture = await seedFixture(db);
  const lowTrustApp = createApp(
    db,
    agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
  );
  const quarantined = await request(lowTrustApp)
    .post(`/api/issues/${fixture.issue.id}/comments`)
    .send({ body: QUARANTINE_PROBE });
  expect(quarantined.status, JSON.stringify(quarantined.body)).toBe(201);
  expect(quarantined.body.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
    sourceIssueId: fixture.issue.id,
    sourceRunId: fixture.runs.lowTrust.id,
    sourceAgentId: fixture.agents.lowTrust.id,
  });

  const ceoApp = createApp(
    db,
    agentActor(fixture, fixture.agents.ceo.id, fixture.runs.ceo.id),
  );
  const plain = await request(ceoApp)
    .post(`/api/issues/${fixture.issue.id}/comments`)
    .send({ body: PLAIN_PROBE });
  expect(plain.status, JSON.stringify(plain.body)).toBe(201);
  expect(plain.body.sourceTrust).toBeNull();
  return {
    ...fixture,
    quarantinedCommentId: quarantined.body.id as string,
    plainCommentId: plain.body.id as string,
  };
}

async function seedDocuments(db: Db, fixture: Fixture) {
  const lowTrustApp = createApp(
    db,
    agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
  );
  const written = await request(lowTrustApp)
    .put(`/api/issues/${fixture.issue.id}/documents/notes`)
    .send({
      title: QUARANTINE_DOC_TITLE,
      format: "markdown",
      body: QUARANTINE_DOC_BODY,
    });
  expect(written.status, JSON.stringify(written.body)).toBe(201);
  expect(written.body.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
  });
  const trusted = await documentService(db).upsertIssueDocument({
    issueId: fixture.issue.id,
    key: "trusted-notes",
    title: TRUSTED_DOC_TITLE,
    format: "markdown",
    body: TRUSTED_DOC_BODY,
    createdByUserId: "board-user",
  });
  expect(trusted.document.sourceTrust).toBeNull();
  return { ...fixture, quarantinedDocument: written.body };
}

const EXPORT_BODY = {
  include: {
    company: true,
    agents: false,
    projects: false,
    issues: true,
    skills: false,
  },
};

describeEmbeddedPostgres(
  "low-trust quarantine company export and plugin comment reads",
  () => {
    let db!: Db;
    let tempDb: Awaited<
      ReturnType<typeof startEmbeddedPostgresTestDatabase>
    > | null = null;

    beforeAll(async () => {
      if (!externalTestDatabaseUrl) {
        tempDb = await startEmbeddedPostgresTestDatabase(
          "paperclip-low-trust-quarantine-export-plugin-",
        );
      }
      db = createDb(externalTestDatabaseUrl ?? tempDb!.connectionString);
    }, 20_000);

    afterEach(async () => {
      await drainHeartbeatRunsToQuiescence(db, heartbeatService(db));
      await db.delete(issueComments);
      await db.delete(issueDocuments);
      await db.delete(documentRevisions);
      await db.delete(documents);
      await db.delete(activityLog);
      await db.delete(heartbeatRunEvents);
      await deleteHeartbeatRunsAndWakeupsAfterActivityLogDrains(db);
      await db.delete(issueWorkProducts);
      await db.delete(issues);
      await db.delete(agentRuntimeState);
      await db.delete(principalPermissionGrants);
      await db.delete(companyMemberships);
      await db.delete(authUsers);
      await db.delete(agents);
      await db.delete(projects);
      await deleteCompanySkillsAfterLateHeartbeatWritesDrain(db);
    });

    afterAll(async () => {
      await db?.$client.end({ timeout: 1 });
      await tempDb?.cleanup();
    });

    it("redacts a quarantined comment from an export requested by an agent", async () => {
      const fixture = await seedComments(db);
      const ceoApp = createApp(
        db,
        agentActor(fixture, fixture.agents.ceo.id, fixture.runs.ceo.id),
      );

      const response = await request(ceoApp)
        .post(`/api/companies/${fixture.company.id}/export`)
        .send(EXPORT_BODY);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      const exported = JSON.stringify(response.body);
      expect(exported).not.toContain(QUARANTINE_PROBE);
      expect(exported).toContain(LOW_TRUST_QUARANTINED_BODY);
      expect(exported).toContain(PLAIN_PROBE);
    });

    it("redacts a quarantined comment from a plugin host listComments read", async () => {
      const fixture = await seedComments(db);
      const services = buildHostServices(
        db,
        "plugin-record-id",
        "export-plugin-quarantine-test",
        createEventBusStub(),
      );

      const comments = await services.issues.listComments({
        issueId: fixture.issue.id,
        companyId: fixture.company.id,
      });
      const serialized = JSON.stringify(comments);
      expect(serialized).not.toContain(QUARANTINE_PROBE);
      expect(serialized).toContain(LOW_TRUST_QUARANTINED_BODY);
      expect(serialized).toContain(PLAIN_PROBE);
    });

    it("redacts a quarantined document from a plugin host issueDocuments.get read", async () => {
      const fixture = await seedComments(db);
      const lowTrustApp = createApp(
        db,
        agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
      );
      const written = await request(lowTrustApp)
        .put(`/api/issues/${fixture.issue.id}/documents/notes`)
        .send({ title: "Notes", format: "markdown", body: QUARANTINE_PROBE });
      expect(written.status, JSON.stringify(written.body)).toBe(201);
      expect(written.body.sourceTrust).toMatchObject({ preset: LOW_TRUST_REVIEW_PRESET, disposition: "quarantined" });
      const services = buildHostServices(
        db,
        "plugin-record-id",
        "export-plugin-quarantine-test",
        createEventBusStub(),
      );

      const doc = await services.issueDocuments.get({
        issueId: fixture.issue.id,
        companyId: fixture.company.id,
        key: "notes",
      });
      const serialized = JSON.stringify(doc);
      expect(serialized).not.toContain(QUARANTINE_PROBE);
      expect(serialized).toContain(LOW_TRUST_QUARANTINED_BODY);
    });

    it("redacts a quarantined work product from an export requested by an agent, and keeps it raw for the board", async () => {
      const fixture = await seedComments(db);
      const lowTrustApp = createApp(
        db,
        agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
      );
      const created = await request(lowTrustApp)
        .post(`/api/issues/${fixture.issue.id}/work-products`)
        .send({ type: "artifact", provider: "test", title: "Low-trust artifact", status: "active", summary: QUARANTINE_PROBE });
      expect(created.status, JSON.stringify(created.body)).toBe(201);
      const ceoApp = createApp(
        db,
        agentActor(fixture, fixture.agents.ceo.id, fixture.runs.ceo.id),
      );

      const agentExport = await request(ceoApp)
        .post(`/api/companies/${fixture.company.id}/export`)
        .send(EXPORT_BODY);
      expect(agentExport.status, JSON.stringify(agentExport.body)).toBe(200);
      expect(JSON.stringify(agentExport.body)).not.toContain(QUARANTINE_PROBE);

      const boardExport = await request(createApp(db, boardActor(fixture)))
        .post(`/api/companies/${fixture.company.id}/export`)
        .send(EXPORT_BODY);
      expect(boardExport.status, JSON.stringify(boardExport.body)).toBe(200);
      expect(JSON.stringify(boardExport.body)).toContain(QUARANTINE_PROBE);
    });

    it("keeps the raw quarantined comment text in an export requested by the board", async () => {
      const fixture = await seedComments(db);
      const boardApp = createApp(db, boardActor(fixture));

      const response = await request(boardApp)
        .post(`/api/companies/${fixture.company.id}/export`)
        .send(EXPORT_BODY);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      const exported = JSON.stringify(response.body);
      expect(exported).toContain(QUARANTINE_PROBE);
      expect(exported).toContain(PLAIN_PROBE);
    });

    it("keeps a non-quarantined comment raw in agent exports and plugin reads", async () => {
      const fixture = await seedComments(db);
      const ceoApp = createApp(
        db,
        agentActor(fixture, fixture.agents.ceo.id, fixture.runs.ceo.id),
      );

      const response = await request(ceoApp)
        .post(`/api/companies/${fixture.company.id}/export`)
        .send(EXPORT_BODY);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      expect(JSON.stringify(response.body)).toContain(PLAIN_PROBE);

      const services = buildHostServices(
        db,
        "plugin-record-id",
        "export-plugin-quarantine-test",
        createEventBusStub(),
      );
      const comments = await services.issues.listComments({
        issueId: fixture.issue.id,
        companyId: fixture.company.id,
      });
      expect(JSON.stringify(comments)).toContain(PLAIN_PROBE);
    });

    it("RED: redacts a quarantined document from an agent-requested export while board and trusted documents stay raw", async () => {
      const fixture = await seedDocuments(db, await seedComments(db));
      const ceoApp = createApp(
        db,
        agentActor(fixture, fixture.agents.ceo.id, fixture.runs.ceo.id),
      );

      const agentExport = await request(ceoApp)
        .post(`/api/companies/${fixture.company.id}/export`)
        .send(EXPORT_BODY);
      expect(agentExport.status, JSON.stringify(agentExport.body)).toBe(200);
      const agentExported = JSON.stringify(agentExport.body);
      expect(agentExported).not.toContain(QUARANTINE_DOC_BODY);
      expect(agentExported).not.toContain(QUARANTINE_DOC_TITLE);
      expect(agentExported).toContain(LOW_TRUST_QUARANTINED_BODY);
      expect(agentExported).toContain(TRUSTED_DOC_BODY);
      expect(agentExported).toContain(TRUSTED_DOC_TITLE);

      const boardExport = await request(createApp(db, boardActor(fixture)))
        .post(`/api/companies/${fixture.company.id}/export`)
        .send(EXPORT_BODY);
      expect(boardExport.status, JSON.stringify(boardExport.body)).toBe(200);
      const boardExported = JSON.stringify(boardExport.body);
      expect(boardExported).toContain(QUARANTINE_DOC_BODY);
      expect(boardExported).toContain(QUARANTINE_DOC_TITLE);
      expect(boardExported).toContain(TRUSTED_DOC_BODY);
    });

    it("RED: redacts a quarantined document from a plugin host issueDocuments.list read", async () => {
      const fixture = await seedDocuments(db, await seedComments(db));
      const services = buildHostServices(
        db,
        "plugin-record-id",
        "export-plugin-quarantine-test",
        createEventBusStub(),
      );

      const docs = await services.issueDocuments.list({
        issueId: fixture.issue.id,
        companyId: fixture.company.id,
      });
      const serialized = JSON.stringify(docs);
      expect(serialized).not.toContain(QUARANTINE_DOC_BODY);
      expect(serialized).not.toContain(QUARANTINE_DOC_TITLE);
      expect(serialized).toContain(LOW_TRUST_QUARANTINED_BODY);
      expect(serialized).toContain(TRUSTED_DOC_BODY);
      expect(serialized).toContain(TRUSTED_DOC_TITLE);
    });

    it("RED: redacts a quarantined document summary from a plugin host issues.getSubtree includeDocuments read", async () => {
      const fixture = await seedDocuments(db, await seedComments(db));
      const services = buildHostServices(
        db,
        "plugin-record-id",
        "export-plugin-quarantine-test",
        createEventBusStub(),
      );

      const subtree = await services.issues.getSubtree({
        issueId: fixture.issue.id,
        companyId: fixture.company.id,
        includeDocuments: true,
      });
      const serialized = JSON.stringify(subtree);
      expect(serialized).not.toContain(QUARANTINE_DOC_BODY);
      expect(serialized).not.toContain(QUARANTINE_DOC_TITLE);
      expect(serialized).toContain(TRUSTED_DOC_TITLE);
      const summaries = subtree.documents?.[fixture.issue.id] ?? [];
      expect(
        summaries.find((summary) => summary.key === "notes"),
      ).toMatchObject({
        key: "notes",
        title: null,
        sourceTrust: expect.objectContaining({
          preset: LOW_TRUST_REVIEW_PRESET,
          disposition: "quarantined",
        }),
      });
    });
  },
);
