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
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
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
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { LOW_TRUST_QUARANTINED_BODY } from "../services/source-trust.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl(
  "PAPERCLIP_LOW_TRUST_REST_READ_TEST_DATABASE_URL",
);
const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres =
  externalTestDatabaseUrl || embeddedPostgresSupport.supported
    ? describe
    : describe.skip;

if (!externalTestDatabaseUrl && !embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres low-trust REST read tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

const QUARANTINE_PROBE = "QUARANTINE-PROBE-7";

type Db = ReturnType<typeof createDb>;
type Fixture = Awaited<ReturnType<typeof seedFixture>>;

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
  app.use(errorHandler);
  return app;
}

async function seedFixture(db: Db) {
  const nonce = randomUUID().slice(0, 8);
  const [company] = await db
    .insert(companies)
    .values({
      name: `Quarantine REST read ${nonce}`,
      issuePrefix: uniqueIssuePrefix("QR"),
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
      name: `Quarantine REST project ${nonce}`,
      status: "in_progress",
    })
    .returning();
  const [issue] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: project!.id,
      title: "Quarantine REST read target",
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
  const [standardRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: standard!.id,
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
    agents: { lowTrust: lowTrust!, standard: standard! },
    runs: { lowTrust: lowTrustRun!, standard: standardRun! },
  };
}

async function seedPostedComment(db: Db) {
  const fixture = await seedFixture(db);
  const lowTrustApp = createApp(
    db,
    agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
  );
  const comment = await request(lowTrustApp)
    .post(`/api/issues/${fixture.issue.id}/comments`)
    .send({ body: QUARANTINE_PROBE });
  expect(comment.status, JSON.stringify(comment.body)).toBe(201);
  expect(comment.body.sourceTrust).toMatchObject({
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined",
    sourceIssueId: fixture.issue.id,
    sourceRunId: fixture.runs.lowTrust.id,
    sourceAgentId: fixture.agents.lowTrust.id,
  });
  return { ...fixture, commentId: comment.body.id as string };
}

describeEmbeddedPostgres(
  "low-trust quarantine REST comment reads",
  () => {
    let db!: Db;
    let tempDb: Awaited<
      ReturnType<typeof startEmbeddedPostgresTestDatabase>
    > | null = null;

    beforeAll(async () => {
      if (!externalTestDatabaseUrl) {
        tempDb = await startEmbeddedPostgresTestDatabase(
          "paperclip-low-trust-quarantine-rest-read-",
        );
      }
      db = createDb(externalTestDatabaseUrl ?? tempDb!.connectionString);
    }, 20_000);

    afterEach(async () => {
      await drainHeartbeatRunsToQuiescence(db, heartbeatService(db));
      await db.delete(issueComments);
      await db.delete(activityLog);
      await db.delete(heartbeatRunEvents);
      await deleteHeartbeatRunsAndWakeupsAfterActivityLogDrains(db);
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

    it("keeps board, quarantine-author, and wake-context controls working", async () => {
      const fixture = await seedPostedComment(db);
      const boardApp = createApp(db, boardActor(fixture));
      const lowTrustApp = createApp(
        db,
        agentActor(fixture, fixture.agents.lowTrust.id, fixture.runs.lowTrust.id),
      );
      const standardApp = createApp(
        db,
        agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
      );

      const boardList = await request(boardApp).get(
        `/api/issues/${fixture.issue.id}/comments`,
      );
      expect(boardList.status, JSON.stringify(boardList.body)).toBe(200);
      expect(JSON.stringify(boardList.body)).toContain(QUARANTINE_PROBE);

      const wakeContext = await request(standardApp)
        .get(`/api/issues/${fixture.issue.id}/heartbeat-context`)
        .query({ wakeCommentId: fixture.commentId });
      expect(wakeContext.status, JSON.stringify(wakeContext.body)).toBe(200);
      expect(wakeContext.body.wakeComment?.body).toBe(
        LOW_TRUST_QUARANTINED_BODY,
      );
      expect(JSON.stringify(wakeContext.body)).not.toContain(QUARANTINE_PROBE);

      const ownRead = await request(lowTrustApp).get(
        `/api/issues/${fixture.issue.id}/comments/${fixture.commentId}`,
      );
      expect(ownRead.status, JSON.stringify(ownRead.body)).toBe(200);
      expect(JSON.stringify(ownRead.body)).toContain(QUARANTINE_PROBE);
    });

    it("redacts the quarantined body from another agent's comment list", async () => {
      const fixture = await seedPostedComment(db);
      const standardApp = createApp(
        db,
        agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
      );

      const response = await request(standardApp).get(
        `/api/issues/${fixture.issue.id}/comments`,
      );
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      expect(JSON.stringify(response.body)).not.toContain(QUARANTINE_PROBE);
      expect(JSON.stringify(response.body)).toContain(
        LOW_TRUST_QUARANTINED_BODY,
      );
    });

    it("redacts the quarantined body from another agent's single comment read", async () => {
      const fixture = await seedPostedComment(db);
      const standardApp = createApp(
        db,
        agentActor(fixture, fixture.agents.standard.id, fixture.runs.standard.id),
      );

      const response = await request(standardApp).get(
        `/api/issues/${fixture.issue.id}/comments/${fixture.commentId}`,
      );
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      expect(JSON.stringify(response.body)).not.toContain(QUARANTINE_PROBE);
      expect(JSON.stringify(response.body)).toContain(
        LOW_TRUST_QUARANTINED_BODY,
      );
    });
  },
);
