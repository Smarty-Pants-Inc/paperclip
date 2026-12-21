import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companyMemberships,
  companySkills,
  companies,
  costEvents,
  createDb,
  documentRevisions,
  documents,
  heartbeatRunEvents,
  heartbeatRuns,
  agentWakeupRequests,
  issueComments,
  issueDocuments,
  issues,
  principalPermissionGrants,
  projects,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET, companySearchQuerySchema } from "@paperclipai/shared";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";
import { errorHandler } from "../middleware/index.js";
import { activityRoutes } from "../routes/activity.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { activityService } from "../services/activity.js";
import { companySearchService } from "../services/company-search.js";
import { documentService } from "../services/documents.js";
import {
  buildLowTrustSourceTrust,
  buildSourceTrustReader,
  LOW_TRUST_QUARANTINED_BODY,
  REDACT_READER,
} from "../services/source-trust.js";

const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl(
  "PAPERCLIP_LOW_TRUST_TEST_DATABASE_URL",
);
const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres =
  externalTestDatabaseUrl || embeddedPostgresSupport.supported
    ? describe
    : describe.skip;

if (!externalTestDatabaseUrl && !embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres low-trust quarantine read-path tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

type Db = ReturnType<typeof createDb>;
type Fixture = Awaited<ReturnType<typeof seedFixture>>;

const DOCUMENT_TEXT = "QPROBE-DOC-41";
const PLAN_TEXT = "QPROBE-PLAN-41";
const TRUSTED_DOCUMENT_TEXT = "QPROBE-TRUSTED-41";
const COMMENT_TEXT = "QPROBE-CMT-41";
const SEARCH_TERM = "QPROBE";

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
        membershipRole: "owner",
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
  app.use("/api", agentRoutes(db));
  app.use("/api", activityRoutes(db));
  app.use("/api", issueRoutes(db, {} as any));
  app.use(errorHandler);
  return app;
}

async function seedFixture(db: Db): Promise<{
  company: typeof companies.$inferSelect;
  agents: {
    lowTrust: typeof agents.$inferSelect;
    standard: typeof agents.$inferSelect;
  };
  projects: { allowed: typeof projects.$inferSelect };
  issues: {
    root: typeof issues.$inferSelect;
    target: typeof issues.$inferSelect;
  };
  runs: {
    lowTrust: typeof heartbeatRuns.$inferSelect;
    standard: typeof heartbeatRuns.$inferSelect;
  };
}> {
  const nonce = randomUUID().slice(0, 8);
  const [company] = await db
    .insert(companies)
    .values({
      name: `Quarantine read paths ${nonce}`,
      issuePrefix: uniqueIssuePrefix("QLT"),
      defaultResponsibleUserId: "board-user",
    })
    .returning();
  await db
    .insert(authUsers)
    .values({
      id: "board-user",
      name: "Owner",
      email: `owner-${nonce}@example.test`,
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
  const [allowedProject] = await db
    .insert(projects)
    .values({
      companyId: company!.id,
      name: `Allowed ${nonce}`,
      status: "in_progress",
    })
    .returning();

  const [standard] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "Standard Engineer",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    })
    .returning();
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
        authorizationPolicy: {
          trustBoundary: {
            mode: LOW_TRUST_REVIEW_PRESET,
            companyId: company!.id,
            projectIds: [allowedProject!.id],
            rootIssueId: null as unknown as string,
            issueIds: [] as string[],
            allowedAgentIds: [standard!.id],
          },
        },
      },
    })
    .returning();

  const [root] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: allowedProject!.id,
      title: "Review root",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: standard!.id,
      responsibleUserId: "board-user",
    })
    .returning();
  const [target] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: allowedProject!.id,
      parentId: root!.id,
      title: "Assigned low-trust review",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: lowTrust!.id,
      responsibleUserId: "board-user",
    })
    .returning();

  const trustBoundary = {
    mode: LOW_TRUST_REVIEW_PRESET,
    companyId: company!.id,
    projectIds: [allowedProject!.id],
    rootIssueId: root!.id,
    issueIds: [root!.id, target!.id],
    allowedAgentIds: [standard!.id],
  };
  await db
    .update(agents)
    .set({
      permissions: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        authorizationPolicy: { trustBoundary },
      },
    })
    .where(eq(agents.id, lowTrust!.id));
  lowTrust!.permissions = {
    trustPreset: LOW_TRUST_REVIEW_PRESET,
    authorizationPolicy: { trustBoundary },
  };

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
        issueId: target!.id,
        executionPolicy,
      },
    })
    .returning();
  const [standardRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: standard!.id,
      status: "running",
      contextSnapshot: { issueId: target!.id },
    })
    .returning();
  await db
    .update(issues)
    .set({
      checkoutRunId: lowTrustRun!.id,
      executionRunId: lowTrustRun!.id,
      executionPolicy,
    })
    .where(eq(issues.id, target!.id));
  target!.checkoutRunId = lowTrustRun!.id;
  target!.executionRunId = lowTrustRun!.id;
  target!.executionPolicy = executionPolicy;

  return {
    company: company!,
    agents: { lowTrust: lowTrust!, standard: standard! },
    projects: { allowed: allowedProject! },
    issues: { root: root!, target: target! },
    runs: { lowTrust: lowTrustRun!, standard: standardRun! },
  };
}

async function writeLowTrustDocument(
  db: Db,
  fixture: Fixture,
  key: string,
  title: string,
  body: string,
) {
  const lowTrustApp = createApp(
    db,
    agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
  );
  const response = await request(lowTrustApp)
    .put(`/api/issues/${fixture.issues.target.id}/documents/${key}`)
    .send({ title, format: "markdown", body });
  expect(
    response.status,
    `low-trust document write failed: ${JSON.stringify(response.body)}`,
  ).toBe(201);
  expect(response.body.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
  });
  return response.body as {
    id: string;
    key: string;
    sourceTrust?: Record<string, unknown>;
  };
}

async function writeTrustedDocument(
  db: Db,
  fixture: Fixture,
  key: string,
  title: string,
  body: string,
) {
  const saved = await documentService(db).upsertIssueDocument({
    issueId: fixture.issues.target.id,
    key,
    title,
    format: "markdown",
    body,
    createdByUserId: "board-user",
  });
  expect(saved.document.sourceTrust).toBeNull();
  return saved.document;
}

async function writeLowTrustOutputs(db: Db, fixture: Fixture) {
  const lowTrustApp = createApp(
    db,
    agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
  );
  const targetId = fixture.issues.target.id;

  const documentResponse = await request(lowTrustApp)
    .put(`/api/issues/${targetId}/documents/notes`)
    .send({ title: "Notes", format: "markdown", body: DOCUMENT_TEXT });
  expect(
    documentResponse.status,
    `low-trust document write failed: ${JSON.stringify(documentResponse.body)}`,
  ).toBe(201);

  const commentResponse = await request(lowTrustApp)
    .post(`/api/issues/${targetId}/comments`)
    .send({ body: COMMENT_TEXT });
  expect(
    commentResponse.status,
    `low-trust comment write failed: ${JSON.stringify(commentResponse.body)}`,
  ).toBe(201);

  return {
    lowTrustApp,
    document: documentResponse.body as {
      id: string;
      sourceTrust?: Record<string, unknown>;
    },
    comment: commentResponse.body as {
      id: string;
      sourceTrust?: Record<string, unknown>;
    },
  };
}

async function expectStandardMayReadTarget(db: Db, fixture: Fixture) {
  const standardApp = createApp(
    db,
    agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
  );
  const read = await request(standardApp).get(
    `/api/issues/${fixture.issues.target.id}`,
  );
  expect(
    read.status,
    `standard agent must be able to read the target task: ${JSON.stringify(read.body)}`,
  ).toBe(200);
  return standardApp;
}

const PUBLIC_COMMENT_TEXT = "QPROBE public non-quarantined comment";

async function addNonQuarantinedComment(db: Db, fixture: Fixture) {
  const [comment] = await db
    .insert(issueComments)
    .values({
      companyId: fixture.company.id,
      issueId: fixture.issues.target.id,
      authorType: "user",
      authorUserId: "board-user",
      body: PUBLIC_COMMENT_TEXT,
    })
    .returning();
  return comment!;
}

function searchCountsTotal(body: {
  countsByType?: Record<string, number>;
}) {
  return Object.values(body.countsByType ?? {}).reduce(
    (sum, value) => sum + Number(value ?? 0),
    0,
  );
}

describeEmbeddedPostgres(
  "low-trust quarantine on additional read paths",
  () => {
    let db!: Db;
    let tempDb: Awaited<
      ReturnType<typeof startEmbeddedPostgresTestDatabase>
    > | null = null;

    beforeAll(async () => {
      if (!externalTestDatabaseUrl) {
        tempDb = await startEmbeddedPostgresTestDatabase(
          "paperclip-low-trust-quarantine-more-paths-",
        );
      }
      db = createDb(externalTestDatabaseUrl ?? tempDb!.connectionString);
    }, 20_000);

    afterEach(async () => {
      await drainHeartbeatRunsToQuiescence(db, heartbeatService(db));
      await db.delete(issueDocuments);
      await db.delete(documentRevisions);
      await db.delete(documents);
      await db.delete(issueComments);
      await db.delete(activityLog);
      await db.delete(heartbeatRunEvents);
      await deleteHeartbeatRunsAndWakeupsAfterActivityLogDrains(db);
      await db.delete(issues);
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

    it("board controls read both quarantined texts from the document, revision, search and activity paths", async () => {
      const fixture = await seedFixture(db);
      const { document, comment } = await writeLowTrustOutputs(db, fixture);
      expect(document.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
      });
      expect(comment.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
      });

      await expectStandardMayReadTarget(db, fixture);
      const boardApp = createApp(db, boardActor(fixture));
      const targetId = fixture.issues.target.id;

      const documentRead = await request(boardApp).get(
        `/api/issues/${targetId}/documents/notes`,
      );
      expect(
        documentRead.status,
        `board document read failed: ${JSON.stringify(documentRead.body)}`,
      ).toBe(200);
      expect(JSON.stringify(documentRead.body)).toContain(DOCUMENT_TEXT);

      const revisionsRead = await request(boardApp).get(
        `/api/issues/${targetId}/documents/notes/revisions`,
      );
      expect(
        revisionsRead.status,
        `board revision read failed: ${JSON.stringify(revisionsRead.body)}`,
      ).toBe(200);
      expect(JSON.stringify(revisionsRead.body)).toContain(DOCUMENT_TEXT);

      const searchRead = await request(boardApp).get(
        `/api/companies/${fixture.company.id}/search`,
      ).query({ q: SEARCH_TERM });
      expect(
        searchRead.status,
        `board company search failed: ${JSON.stringify(searchRead.body)}`,
      ).toBe(200);
      expect(JSON.stringify(searchRead.body)).toContain(DOCUMENT_TEXT);
      expect(JSON.stringify(searchRead.body)).toContain(COMMENT_TEXT);

      const activityRead = await request(boardApp)
        .get(`/api/issues/${targetId}/activity`)
        .query({ view: "comment-inputs", commentIds: comment.id });
      expect(
        activityRead.status,
        `board comment-inputs activity read failed: ${JSON.stringify(activityRead.body)}`,
      ).toBe(200);
      expect(JSON.stringify(activityRead.body)).toContain(COMMENT_TEXT);
    });

    it("standard agent document read and revisions read omit quarantined low-trust text", async () => {
      const fixture = await seedFixture(db);
      await writeLowTrustOutputs(db, fixture);
      const standardApp = await expectStandardMayReadTarget(db, fixture);
      const targetId = fixture.issues.target.id;

      const documentRead = await request(standardApp).get(
        `/api/issues/${targetId}/documents/notes`,
      );
      expect([200, 404]).toContain(documentRead.status);
      expect
        .soft(
          JSON.stringify(documentRead.body),
          `standard agent document read leaked quarantined low-trust document text (status ${documentRead.status})`,
        )
        .not.toContain(DOCUMENT_TEXT);

      const revisionsRead = await request(standardApp).get(
        `/api/issues/${targetId}/documents/notes/revisions`,
      );
      expect([200, 404]).toContain(revisionsRead.status);
      expect
        .soft(
          JSON.stringify(revisionsRead.body),
          `standard agent document revisions read leaked quarantined low-trust document text (status ${revisionsRead.status})`,
        )
        .not.toContain(DOCUMENT_TEXT);
    });

    it("standard agent company search omits raw quarantined low-trust hit text", async () => {
      const fixture = await seedFixture(db);
      await writeLowTrustOutputs(db, fixture);
      const standardApp = await expectStandardMayReadTarget(db, fixture);

      const searchRead = await request(standardApp).get(
        `/api/companies/${fixture.company.id}/search`,
      ).query({ q: SEARCH_TERM });
      expect(
        searchRead.status,
        `standard agent company search failed: ${JSON.stringify(searchRead.body)}`,
      ).toBe(200);
      const serialized = JSON.stringify(searchRead.body);
      expect
        .soft(
          serialized,
          "standard agent company search leaked raw quarantined low-trust document text",
        )
        .not.toContain(DOCUMENT_TEXT);
      expect
        .soft(
          serialized,
          "standard agent company search leaked raw quarantined low-trust comment text",
        )
        .not.toContain(COMMENT_TEXT);
    });

    it("standard agent company search treats quarantined-only words as zero hits with an unchanged total", async () => {
      const fixture = await seedFixture(db);
      await writeLowTrustOutputs(db, fixture);
      const standardApp = await expectStandardMayReadTarget(db, fixture);

      const searchTerm = await request(standardApp)
        .get(`/api/companies/${fixture.company.id}/search`)
        .query({ q: SEARCH_TERM });
      expect(searchTerm.status).toBe(200);
      expect(searchTerm.body.results).toEqual([]);
      expect(searchCountsTotal(searchTerm.body)).toBe(0);
      expect(searchTerm.body.countsByType).toMatchObject({
        issue: 0,
        comment: 0,
        document: 0,
        artifact: 0,
        agent: 0,
        project: 0,
      });
      expect(searchTerm.body.filterOptionCounts.status).toEqual({});
      expect(searchTerm.body.hasMore).toBe(false);

      for (const uniqueTerm of [DOCUMENT_TEXT, COMMENT_TEXT]) {
        const read = await request(standardApp)
          .get(`/api/companies/${fixture.company.id}/search`)
          .query({ q: uniqueTerm });
        expect(read.status, uniqueTerm).toBe(200);
        expect(read.body.results, uniqueTerm).toEqual([]);
        expect(searchCountsTotal(read.body), uniqueTerm).toBe(0);
        expect(JSON.stringify(read.body.results), uniqueTerm).toBe("[]");
      }
    });

    it("standard agent company search matches only the non-quarantined copy while the board and low-trust reader search raw", async () => {
      const fixture = await seedFixture(db);
      await writeLowTrustOutputs(db, fixture);
      const standardApp = await expectStandardMayReadTarget(db, fixture);

      const boardApp = createApp(db, boardActor(fixture));
      const boardRead = await request(boardApp)
        .get(`/api/companies/${fixture.company.id}/search`)
        .query({ q: SEARCH_TERM });
      expect(boardRead.status).toBe(200);
      const boardSerialized = JSON.stringify(boardRead.body);
      expect(boardSerialized).toContain(DOCUMENT_TEXT);
      expect(boardSerialized).toContain(COMMENT_TEXT);
      const boardIssue = boardRead.body.results.find(
        (result: { type: string; id: string }) =>
          result.type === "issue" && result.id === fixture.issues.target.id,
      );
      expect(boardIssue?.matchedFields).toEqual(
        expect.arrayContaining(["comment", "document"]),
      );
      expect(boardRead.body.countsByType).toMatchObject({
        comment: 1,
        document: 1,
        artifact: 1,
      });

      const lowTrustReader = await buildSourceTrustReader({
        db,
        issue: fixture.issues.target,
        actor: {
          actorType: "agent",
          actorId: fixture.agents.lowTrust.id,
          agentId: fixture.agents.lowTrust.id,
          runId: fixture.runs.lowTrust.id,
        },
      });
      expect(lowTrustReader.allowsRaw).toBe(true);
      const lowTrustResult = await companySearchService(db).search(
        fixture.company.id,
        companySearchQuerySchema.parse({ q: SEARCH_TERM }),
        { sourceTrustReader: lowTrustReader },
      );
      const lowTrustSerialized = JSON.stringify(lowTrustResult);
      expect(lowTrustSerialized).toContain(DOCUMENT_TEXT);
      expect(lowTrustSerialized).toContain(COMMENT_TEXT);

      await addNonQuarantinedComment(db, fixture);
      const standardRead = await request(standardApp)
        .get(`/api/companies/${fixture.company.id}/search`)
        .query({ q: SEARCH_TERM });
      expect(standardRead.status).toBe(200);
      const standardSerialized = JSON.stringify(standardRead.body);
      expect(standardSerialized).not.toContain(DOCUMENT_TEXT);
      expect(standardSerialized).not.toContain(COMMENT_TEXT);
      expect(standardRead.body.results).toHaveLength(1);
      expect(standardRead.body.results[0].type).toBe("issue");
      expect(standardRead.body.results[0].matchedFields).toEqual(["comment"]);
      expect(standardRead.body.results[0].snippets.length).toBeGreaterThan(0);
      for (const snippet of standardRead.body.results[0].snippets) {
        expect(snippet.field).toBe("comment");
        expect(snippet.text).toContain(PUBLIC_COMMENT_TEXT);
      }
      expect(standardRead.body.countsByType).toMatchObject({
        issue: 0,
        comment: 1,
        document: 0,
        artifact: 0,
      });
    });

    it("standard agent company search extract obeys the quarantined-text pre-match rule", async () => {
      const fixture = await seedFixture(db);
      await writeLowTrustOutputs(db, fixture);
      const standardApp = await expectStandardMayReadTarget(db, fixture);

      const quarantinedOnly = await request(standardApp)
        .get(`/api/companies/${fixture.company.id}/search/extract`)
        .query({ contains: SEARCH_TERM });
      expect(quarantinedOnly.status).toBe(200);
      expect(quarantinedOnly.body.results).toEqual([]);
      expect(quarantinedOnly.body.hasMore).toBe(false);
      expect(quarantinedOnly.body.truncated).toBe(false);
      const quarantinedSerialized = JSON.stringify(quarantinedOnly.body);
      expect(quarantinedSerialized).not.toContain(DOCUMENT_TEXT);
      expect(quarantinedSerialized).not.toContain(COMMENT_TEXT);

      await addNonQuarantinedComment(db, fixture);
      const withPublicComment = await request(standardApp)
        .get(`/api/companies/${fixture.company.id}/search/extract`)
        .query({ contains: SEARCH_TERM });
      expect(withPublicComment.status).toBe(200);
      expect(withPublicComment.body.results).toHaveLength(1);
      const publicSerialized = JSON.stringify(withPublicComment.body);
      expect(publicSerialized).toContain(PUBLIC_COMMENT_TEXT);
      expect(publicSerialized).not.toContain(DOCUMENT_TEXT);
      expect(publicSerialized).not.toContain(COMMENT_TEXT);
      expect(withPublicComment.body.results[0].matches).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            field: "comment",
            excerpt: PUBLIC_COMMENT_TEXT,
          }),
        ]),
      );
      expect(
        withPublicComment.body.results[0].matches.every(
          (match: { field: string }) => match.field === "comment",
        ),
      ).toBe(true);

      const boardApp = createApp(db, boardActor(fixture));
      const boardDocumentExtract = await request(boardApp)
        .get(`/api/companies/${fixture.company.id}/search/extract`)
        .query({ contains: DOCUMENT_TEXT });
      expect(boardDocumentExtract.status).toBe(200);
      expect(boardDocumentExtract.body.results).toHaveLength(1);
      expect(JSON.stringify(boardDocumentExtract.body)).toContain(
        DOCUMENT_TEXT,
      );
      expect(boardDocumentExtract.body.results[0].matches).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ field: "document_body" }),
        ]),
      );

      const boardCommentExtract = await request(boardApp)
        .get(`/api/companies/${fixture.company.id}/search/extract`)
        .query({ contains: COMMENT_TEXT });
      expect(boardCommentExtract.status).toBe(200);
      expect(boardCommentExtract.body.results).toHaveLength(1);
      expect(JSON.stringify(boardCommentExtract.body)).toContain(COMMENT_TEXT);
      expect(boardCommentExtract.body.results[0].matches).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ field: "comment" }),
        ]),
      );
    });

    it("standard agent activity comment-inputs view omits quarantined low-trust comment text", async () => {
      const fixture = await seedFixture(db);
      const { comment } = await writeLowTrustOutputs(db, fixture);
      const standardApp = await expectStandardMayReadTarget(db, fixture);

      const activityRead = await request(standardApp)
        .get(`/api/issues/${fixture.issues.target.id}/activity`)
        .query({ view: "comment-inputs", commentIds: comment.id });
      expect(
        activityRead.status,
        `standard agent comment-inputs activity read failed: ${JSON.stringify(activityRead.body)}`,
      ).toBe(200);
      expect(
        JSON.stringify(activityRead.body),
        "standard agent comment-inputs activity leaked quarantined low-trust comment text",
      ).not.toContain(COMMENT_TEXT);
    });

    it("a batch of 100 comment ids issues one sourceTrust lookup", async () => {
      const fixture = await seedFixture(db);
      const commentIds = Array.from({ length: 100 }, () => randomUUID());
      const bodies = commentIds.map((_, index) => `QPROBE-BATCH-${index}`);
      await db.insert(issueComments).values(commentIds.map((id, index) => ({
        id,
        companyId: fixture.company.id,
        issueId: fixture.issues.target.id,
        body: bodies[index]!,
        authorType: "agent" as const,
        authorAgentId: fixture.agents.lowTrust.id,
        sourceTrust: buildLowTrustSourceTrust({
          issueId: fixture.issues.target.id,
          runId: fixture.runs.lowTrust.id,
          agentId: fixture.agents.lowTrust.id,
        }),
      })));
      await db.insert(activityLog).values(commentIds.map((id, index) => ({
        companyId: fixture.company.id,
        actorType: "agent",
        actorId: fixture.agents.lowTrust.id,
        action: "issue.comment_added",
        entityType: "issue",
        entityId: fixture.issues.target.id,
        details: { commentId: id, bodySnippet: bodies[index]! },
      })));

      let selectCalls = 0;
      const countingDb = new Proxy(db, {
        get(target, prop, receiver) {
          if (prop === "select") {
            return (...args: unknown[]) => {
              selectCalls += 1;
              return (target.select as (...a: unknown[]) => unknown)(...args);
            };
          }
          const value = Reflect.get(target, prop, receiver);
          return typeof value === "function" ? value.bind(target) : value;
        },
      });
      const facts = await activityService(countingDb as Db).inputFactsForIssue(
        fixture.company.id,
        fixture.issues.target.id,
        commentIds,
        REDACT_READER,
      );

      expect(facts).toHaveLength(100);
      expect(selectCalls, "one batch sourceTrust lookup").toBe(1);
      for (const fact of facts) {
        expect((fact.details as { bodySnippet?: string }).bodySnippet).toBe(
          LOW_TRUST_QUARANTINED_BODY,
        );
      }
      expect(JSON.stringify(facts)).not.toContain("QPROBE-BATCH-");
    });

    it("a positively low-trust reader of its own boundary still sees its own raw text", async () => {
      const fixture = await seedFixture(db);
      const { lowTrustApp, comment } = await writeLowTrustOutputs(db, fixture);

      const activityRead = await request(lowTrustApp)
        .get(`/api/issues/${fixture.issues.target.id}/activity`)
        .query({ view: "comment-inputs", commentIds: comment.id });
      expect(
        activityRead.status,
        `low-trust comment-inputs activity read failed: ${JSON.stringify(activityRead.body)}`,
      ).toBe(200);
      expect(JSON.stringify(activityRead.body)).toContain(COMMENT_TEXT);
    });

    it("a new activity row for a quarantined comment holds no raw snippet", async () => {
      const fixture = await seedFixture(db);
      const { comment } = await writeLowTrustOutputs(db, fixture);

      const rows = await db
        .select({ action: activityLog.action, details: activityLog.details })
        .from(activityLog)
        .where(eq(activityLog.entityId, fixture.issues.target.id));
      const commentRow = rows.find((row) =>
        row.action === "issue.comment_added"
        && (row.details as { commentId?: string } | null)?.commentId === comment.id);
      expect(commentRow).toBeDefined();
      const details = commentRow!.details as Record<string, unknown>;
      expect(details.bodySnippet).toBeUndefined();
      expect(JSON.stringify(details)).not.toContain(COMMENT_TEXT);
    });

    it("RED: standard agent document list omits quarantined low-trust document bodies while controls stay raw", async () => {
      const fixture = await seedFixture(db);
      const { lowTrustApp } = await writeLowTrustOutputs(db, fixture);
      await writeTrustedDocument(
        db,
        fixture,
        "trusted-notes",
        "Trusted control document",
        TRUSTED_DOCUMENT_TEXT,
      );
      const standardApp = await expectStandardMayReadTarget(db, fixture);
      const targetId = fixture.issues.target.id;

      const listRead = await request(standardApp).get(
        `/api/issues/${targetId}/documents`,
      );
      expect(
        listRead.status,
        `standard agent document list failed: ${JSON.stringify(listRead.body)}`,
      ).toBe(200);
      expect(
        JSON.stringify(listRead.body),
        "standard agent document list leaked quarantined low-trust document text",
      ).not.toContain(DOCUMENT_TEXT);
      expect(JSON.stringify(listRead.body)).toContain(
        LOW_TRUST_QUARANTINED_BODY,
      );
      expect(listRead.body.map((doc: { key: string }) => doc.key)).toEqual([
        "notes",
        "trusted-notes",
      ]);
      expect(
        listRead.body.find((doc: { key: string }) => doc.key === "notes"),
      ).toMatchObject({
        key: "notes",
        format: "markdown",
        title: null,
        body: LOW_TRUST_QUARANTINED_BODY,
      });
      expect(
        listRead.body.find((doc: { key: string }) => doc.key === "trusted-notes"),
      ).toMatchObject({
        key: "trusted-notes",
        title: "Trusted control document",
        body: TRUSTED_DOCUMENT_TEXT,
      });

      const boardApp = createApp(db, boardActor(fixture));
      const boardList = await request(boardApp).get(
        `/api/issues/${targetId}/documents`,
      );
      expect(boardList.status, JSON.stringify(boardList.body)).toBe(200);
      expect(JSON.stringify(boardList.body)).toContain(DOCUMENT_TEXT);
      expect(boardList.body.map((doc: { key: string }) => doc.key)).toEqual([
        "notes",
        "trusted-notes",
      ]);

      const lowTrustList = await request(lowTrustApp).get(
        `/api/issues/${targetId}/documents`,
      );
      expect(
        lowTrustList.status,
        `low-trust document list failed: ${JSON.stringify(lowTrustList.body)}`,
      ).toBe(200);
      expect(JSON.stringify(lowTrustList.body)).toContain(DOCUMENT_TEXT);
    });

    it("RED: standard agent issue payload planDocument omits a quarantined low-trust plan body while controls stay raw", async () => {
      const fixture = await seedFixture(db);
      await writeLowTrustDocument(db, fixture, "plan", "Low-trust plan", PLAN_TEXT);
      const standardApp = await expectStandardMayReadTarget(db, fixture);
      const targetId = fixture.issues.target.id;

      const fullRead = await request(standardApp).get(`/api/issues/${targetId}`);
      expect(
        fullRead.status,
        `standard agent issue read failed: ${JSON.stringify(fullRead.body)}`,
      ).toBe(200);
      expect(fullRead.body.planDocument).toMatchObject({
        key: "plan",
        title: null,
        body: LOW_TRUST_QUARANTINED_BODY,
      });
      expect(
        JSON.stringify(fullRead.body.planDocument),
        "standard agent issue payload planDocument leaked quarantined low-trust plan text",
      ).not.toContain(PLAN_TEXT);

      const coreRead = await request(standardApp)
        .get(`/api/issues/${targetId}`)
        .query({ view: "core" });
      expect(
        coreRead.status,
        `standard agent issue core read failed: ${JSON.stringify(coreRead.body)}`,
      ).toBe(200);
      expect(coreRead.body.planDocument).toMatchObject({
        key: "plan",
        title: null,
        body: LOW_TRUST_QUARANTINED_BODY,
      });
      expect(JSON.stringify(coreRead.body.planDocument)).not.toContain(PLAN_TEXT);

      const boardApp = createApp(db, boardActor(fixture));
      const boardRead = await request(boardApp).get(`/api/issues/${targetId}`);
      expect(boardRead.status, JSON.stringify(boardRead.body)).toBe(200);
      expect(boardRead.body.planDocument).toMatchObject({
        key: "plan",
        body: PLAN_TEXT,
      });

      const lowTrustApp = createApp(
        db,
        agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
      );
      const lowTrustRead = await request(lowTrustApp).get(
        `/api/issues/${targetId}`,
      );
      expect(
        lowTrustRead.status,
        `low-trust issue read failed: ${JSON.stringify(lowTrustRead.body)}`,
      ).toBe(200);
      expect(lowTrustRead.body.planDocument).toMatchObject({
        key: "plan",
        body: PLAN_TEXT,
      });
    });

    it("control: a trusted plan document is unchanged for standard, board and low-trust readers", async () => {
      const fixture = await seedFixture(db);
      await writeTrustedDocument(
        db,
        fixture,
        "plan",
        "Trusted plan",
        TRUSTED_DOCUMENT_TEXT,
      );
      const targetId = fixture.issues.target.id;
      for (const actor of [
        agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
        boardActor(fixture),
        agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
      ]) {
        const read = await request(createApp(db, actor)).get(
          `/api/issues/${targetId}`,
        );
        expect(read.status, JSON.stringify(read.body)).toBe(200);
        expect(read.body.planDocument).toMatchObject({
          key: "plan",
          title: "Trusted plan",
          body: TRUSTED_DOCUMENT_TEXT,
        });
      }
    });

    it("standard agent chat bootstrap omits quarantined low-trust comment text", async () => {
      const fixture = await seedFixture(db);
      await writeLowTrustOutputs(db, fixture);
      const standardApp = await expectStandardMayReadTarget(db, fixture);

      const bootstrapRead = await request(standardApp).get(
        `/api/issues/${fixture.issues.target.id}/chat-bootstrap`,
      );
      expect(
        bootstrapRead.status,
        `standard agent chat bootstrap failed: ${JSON.stringify(bootstrapRead.body)}`,
      ).toBe(200);
      expect(JSON.stringify(bootstrapRead.body)).not.toContain(COMMENT_TEXT);
    });
  },
);
