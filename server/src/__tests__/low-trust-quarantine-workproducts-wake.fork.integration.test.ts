import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  costEvents,
  activityLog,
  authUsers,
  agentWakeupRequests,
  agentRuntimeState,
  agents,
  approvals,
  assets,
  companies,
  companyMemberships,
  companySkills,
  createDb,
  documentAnnotationComments,
  documentAnnotationThreads,
  documentRevisions,
  documents,
  externalObjectMentions,
  externalObjects,
  heartbeatRunEvents,
  heartbeatRuns,
  issueAttachments,
  issueApprovals,
  issueComments,
  issueDocuments,
  issueInboxArchives,
  issueRelations,
  issueThreadInteractions,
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
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { LOW_TRUST_QUARANTINED_BODY } from "../services/source-trust.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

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
    `Skipping embedded Postgres low-trust quarantine tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

type Db = ReturnType<typeof createDb>;

const RAW_WORK_PRODUCT_MARKER = "QPROBE-WP-52";
const RAW_STANDARD_WORK_PRODUCT_MARKER = "QPROBE-WP-STANDARD-52";
const RAW_PULL_REQUEST_SUMMARY_MARKER = "QPROBE-WP-PR-52";
const RAW_PULL_REQUEST_URL = "https://github.com/example/paperclip/pull/52";
const RAW_CHILD_COMMENT_MARKER = "QPROBE-CHILD-52";

async function waitFor(
  condition: () => boolean | Promise<boolean>,
  timeoutMs = 20_000,
  intervalMs = 50,
) {
  const startedAt = Date.now();
  while (Date.now() - startedAt < timeoutMs) {
    if (await condition()) return;
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error("Timed out waiting for condition");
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

type Scenario = Awaited<ReturnType<typeof seedScenario>>;

async function seedScenario(db: Db) {
  const nonce = randomUUID().slice(0, 8);
  const [company] = await db
    .insert(companies)
    .values({
      name: `Low trust quarantine ${nonce}`,
      issuePrefix: uniqueIssuePrefix("LTQ"),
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
      name: `Quarantine project ${nonce}`,
      status: "in_progress",
    })
    .returning();

  const [standard] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "Standard Parent Agent",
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
      name: "Low Trust Child Agent",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    })
    .returning();

  const [parent] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: project!.id,
      title: "Parent task owned by standard agent",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: standard!.id,
      responsibleUserId: "board-user",
    })
    .returning();
  const [child] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: project!.id,
      parentId: parent!.id,
      title: "Low-trust child task",
      status: "in_progress",
      priority: "medium",
      responsibleUserId: "board-user",
    })
    .returning();

  const trustBoundary = {
    mode: LOW_TRUST_REVIEW_PRESET,
    companyId: company!.id,
    projectIds: [project!.id],
    rootIssueId: parent!.id,
    issueIds: [parent!.id, child!.id],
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
        issueId: child!.id,
        executionPolicy,
      },
    })
    .returning();
  const [standardRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: standard!.id,
      status: "succeeded",
      finishedAt: new Date(),
      contextSnapshot: { issueId: child!.id },
    })
    .returning();

  await db
    .update(issues)
    .set({
      assigneeAgentId: lowTrust!.id,
      checkoutRunId: lowTrustRun!.id,
      executionRunId: lowTrustRun!.id,
      executionPolicy,
    })
    .where(eq(issues.id, child!.id));
  child!.assigneeAgentId = lowTrust!.id;
  child!.checkoutRunId = lowTrustRun!.id;
  child!.executionRunId = lowTrustRun!.id;
  child!.executionPolicy = executionPolicy;

  const board = createApp(db, {
    type: "board",
    userId: "board-user",
    companyIds: [company!.id],
    memberships: [
      {
        companyId: company!.id,
        membershipRole: "operator",
        status: "active",
      },
    ],
    isInstanceAdmin: true,
    source: "local_implicit",
  });
  const lowTrustApp = createApp(db, {
    type: "agent",
    agentId: lowTrust!.id,
    companyId: company!.id,
    runId: lowTrustRun!.id,
    source: "agent_jwt",
  });
  const standardApp = createApp(db, {
    type: "agent",
    agentId: standard!.id,
    companyId: company!.id,
    runId: standardRun!.id,
    source: "agent_jwt",
  });

  const workProduct = await request(lowTrustApp)
    .post(`/api/issues/${child!.id}/work-products`)
    .send({
      type: "artifact",
      provider: "test",
      title: "Low-trust review artifact",
      status: "active",
      summary: RAW_WORK_PRODUCT_MARKER,
    });
  if (workProduct.status !== 201) {
    throw new Error(
      `Low-trust work product create failed: ${workProduct.status} ${JSON.stringify(workProduct.body)}`,
    );
  }

  const standardWorkProduct = await request(board)
    .post(`/api/issues/${child!.id}/work-products`)
    .send({
      type: "artifact",
      provider: "test",
      title: "Standard artifact",
      status: "active",
      summary: RAW_STANDARD_WORK_PRODUCT_MARKER,
    });
  if (standardWorkProduct.status !== 201) {
    throw new Error(
      `Standard work product create failed: ${standardWorkProduct.status} ${JSON.stringify(standardWorkProduct.body)}`,
    );
  }

  const lowTrustPullRequest = await request(lowTrustApp)
    .post(`/api/issues/${child!.id}/work-products`)
    .send({
      type: "pull_request",
      provider: "github",
      externalId: "52",
      title: "Low-trust pull request",
      url: RAW_PULL_REQUEST_URL,
      status: "active",
      summary: RAW_PULL_REQUEST_SUMMARY_MARKER,
    });
  if (lowTrustPullRequest.status !== 201) {
    throw new Error(
      `Low-trust pull request create failed: ${lowTrustPullRequest.status} ${JSON.stringify(lowTrustPullRequest.body)}`,
    );
  }

  const comment = await request(lowTrustApp)
    .post(`/api/issues/${child!.id}/comments`)
    .send({ body: RAW_CHILD_COMMENT_MARKER });
  if (comment.status !== 201) {
    throw new Error(
      `Low-trust comment create failed: ${comment.status} ${JSON.stringify(comment.body)}`,
    );
  }

  const finished = await request(lowTrustApp)
    .patch(`/api/issues/${child!.id}`)
    .send({ status: "done" });
  if (finished.status !== 200) {
    throw new Error(
      `Low-trust child completion failed: ${finished.status} ${JSON.stringify(finished.body)}`,
    );
  }

  await waitFor(async () => {
    const rows = await db
      .select({ id: agentWakeupRequests.id })
      .from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.agentId, standard!.id));
    return rows.length > 0;
  });

  return {
    company: company!,
    project: project!,
    agents: { standard: standard!, lowTrust: lowTrust! },
    issues: { parent: parent!, child: child! },
    runs: { lowTrust: lowTrustRun!, standard: standardRun! },
    apps: { board, lowTrustApp, standardApp },
    workProductResponse: workProduct.body,
    standardWorkProductResponse: standardWorkProduct.body,
    lowTrustPullRequestResponse: lowTrustPullRequest.body,
    commentResponse: comment.body,
  };
}

describeEmbeddedPostgres(
  "low-trust quarantined output does not reach a standard agent through work products, issue detail or child-completion wake (RED)",
  () => {
    let db!: Db;
    let tempDb: Awaited<
      ReturnType<typeof startEmbeddedPostgresTestDatabase>
    > | null = null;
    let scenario!: Scenario;

    beforeAll(async () => {
      if (!externalTestDatabaseUrl) {
        tempDb = await startEmbeddedPostgresTestDatabase(
          "paperclip-low-trust-quarantine-wp-wake-",
        );
      }
      db = createDb(externalTestDatabaseUrl ?? tempDb!.connectionString);
      scenario = await seedScenario(db);
    }, 120_000);

    afterAll(async () => {
      if (!db) return;
      await drainHeartbeatRunsToQuiescence(db, heartbeatService(db));
      await db.delete(issueThreadInteractions);
      await db.delete(issueApprovals);
      await db.delete(approvals);
      await db.delete(issueWorkProducts);
      await db.delete(issueAttachments);
      await db.delete(assets);
      await db.delete(externalObjectMentions);
      await db.delete(externalObjects);
      await db.delete(documentAnnotationComments);
      await db.delete(documentAnnotationThreads);
      await db.delete(issueDocuments);
      await db.delete(documentRevisions);
      await db.delete(documents);
      await db.delete(issueComments);
      await db.delete(issueRelations);
      await db.delete(issueInboxArchives);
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
      await db.$client.end({ timeout: 1 });
      await tempDb?.cleanup();
    }, 120_000);

    it("CONTROL: board still reads the raw work product and child comment, and L's comment is stamped quarantined", async () => {
      const { apps, issues, agents, runs } = scenario;

      expect(scenario.commentResponse.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
        sourceIssueId: issues.child.id,
        sourceRunId: runs.lowTrust.id,
        sourceAgentId: agents.lowTrust.id,
      });

      const boardWorkProducts = await request(apps.board).get(
        `/api/issues/${issues.child.id}/work-products`,
      );
      expect(
        boardWorkProducts.status,
        JSON.stringify(boardWorkProducts.body),
      ).toBe(200);
      expect(JSON.stringify(boardWorkProducts.body)).toContain(
        RAW_WORK_PRODUCT_MARKER,
      );

      const boardIssue = await request(apps.board).get(
        `/api/issues/${issues.child.id}`,
      );
      expect(boardIssue.status, JSON.stringify(boardIssue.body)).toBe(200);
      expect(JSON.stringify(boardIssue.body)).toContain(RAW_WORK_PRODUCT_MARKER);

      const boardComments = await request(apps.board).get(
        `/api/issues/${issues.child.id}/comments`,
      );
      expect(
        boardComments.status,
        JSON.stringify(boardComments.body),
      ).toBe(200);
      expect(JSON.stringify(boardComments.body)).toContain(
        RAW_CHILD_COMMENT_MARKER,
      );
    });

    it("RED: standard agent S work-products read has no QPROBE-WP-52", async () => {
      const { apps, issues } = scenario;
      const response = await request(apps.standardApp).get(
        `/api/issues/${issues.child.id}/work-products`,
      );
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      const serialized = JSON.stringify(response.body);
      expect(
        serialized.includes(RAW_WORK_PRODUCT_MARKER),
        `S's work-products read must not expose ${RAW_WORK_PRODUCT_MARKER}; expected ${LOW_TRUST_QUARANTINED_BODY} or no summary; got: ${serialized}`,
      ).toBe(false);
    });

    it("RED: standard agent S issue detail read has no QPROBE-WP-52", async () => {
      const { apps, issues } = scenario;
      const response = await request(apps.standardApp).get(
        `/api/issues/${issues.child.id}`,
      );
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      const serialized = JSON.stringify(response.body);
      const workProducts = (response.body as { workProducts?: unknown }).workProducts;
      expect(
        serialized.includes(RAW_WORK_PRODUCT_MARKER),
        `S's issue-detail read must not expose ${RAW_WORK_PRODUCT_MARKER}; expected ${LOW_TRUST_QUARANTINED_BODY} or no summary; got workProducts: ${JSON.stringify(workProducts)}`,
      ).toBe(false);
    });

    it("L reads its own quarantined work product raw through the list and issue detail", async () => {
      const { apps, issues } = scenario;
      const list = await request(apps.lowTrustApp).get(
        `/api/issues/${issues.child.id}/work-products`,
      );
      expect(list.status, JSON.stringify(list.body)).toBe(200);
      expect(JSON.stringify(list.body)).toContain(RAW_WORK_PRODUCT_MARKER);

      const detail = await request(apps.lowTrustApp).get(
        `/api/issues/${issues.child.id}`,
      );
      expect(detail.status, JSON.stringify(detail.body)).toBe(200);
      expect(JSON.stringify(detail.body)).toContain(RAW_WORK_PRODUCT_MARKER);
    });

    it("a standard agent's work product stays raw for S", async () => {
      const { apps, issues } = scenario;
      const list = await request(apps.standardApp).get(
        `/api/issues/${issues.child.id}/work-products`,
      );
      expect(list.status, JSON.stringify(list.body)).toBe(200);
      expect(JSON.stringify(list.body)).toContain(RAW_STANDARD_WORK_PRODUCT_MARKER);

      const detail = await request(apps.standardApp).get(
        `/api/issues/${issues.child.id}`,
      );
      expect(detail.status, JSON.stringify(detail.body)).toBe(200);
      expect(JSON.stringify(detail.body)).toContain(RAW_STANDARD_WORK_PRODUCT_MARKER);
    });

    it("a quarantined pull_request work product url follows the same rule", async () => {
      const { apps, issues, lowTrustPullRequestResponse } = scenario;
      const pullRequestId = (lowTrustPullRequestResponse as { id: string }).id;

      for (const [name, app] of [
        ["board", apps.board],
        ["low-trust author", apps.lowTrustApp],
      ] as const) {
        const list = await request(app).get(
          `/api/issues/${issues.child.id}/work-products`,
        );
        expect(list.status, `${name}: ${JSON.stringify(list.body)}`).toBe(200);
        const row = (list.body as Array<{ id: string; url: string | null }>).find(
          (product) => product.id === pullRequestId,
        );
        expect(row?.url, name).toBe(RAW_PULL_REQUEST_URL);
        expect(JSON.stringify(list.body), name).toContain(RAW_PULL_REQUEST_URL);
      }

      for (const [name, app] of [["standard agent", apps.standardApp]] as const) {
        const list = await request(app).get(
          `/api/issues/${issues.child.id}/work-products`,
        );
        expect(list.status, `${name}: ${JSON.stringify(list.body)}`).toBe(200);
        const row = (list.body as Array<{ id: string; title: string; summary: string | null; url: string | null; type: string; status: string }>).find(
          (product) => product.id === pullRequestId,
        );
        expect(row, name).toMatchObject({
          type: "pull_request",
          status: "active",
          url: null,
        });
        expect(JSON.stringify(list.body), name).not.toContain(RAW_PULL_REQUEST_URL);
        expect(JSON.stringify(list.body), name).not.toContain(RAW_PULL_REQUEST_SUMMARY_MARKER);

        const detail = await request(app).get(
          `/api/issues/${issues.child.id}`,
        );
        expect(detail.status, `${name}: ${JSON.stringify(detail.body)}`).toBe(200);
        const detailRow = (detail.body as { workProducts?: Array<{ id: string; url: string | null }> }).workProducts?.find(
          (product) => product.id === pullRequestId,
        );
        expect(detailRow?.url, name).toBeNull();
        expect(JSON.stringify(detail.body), name).not.toContain(RAW_PULL_REQUEST_URL);
        expect(JSON.stringify(detail.body), name).not.toContain(RAW_PULL_REQUEST_SUMMARY_MARKER);
      }
    });

    it("RED: the children-completed wake row for S has no QPROBE-CHILD-52", async () => {
      const { issues, agents, apps } = scenario;
      const wakeRows = await db
        .select()
        .from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.agentId, agents.standard.id));
      const wake = wakeRows.find(
        (row) =>
          row.reason === "issue_children_completed" &&
          (row.payload as Record<string, unknown> | null)?.issueId ===
            issues.parent.id,
      );
      if (!wake) {
        throw new Error(
          `No issue_children_completed wake row for S on P. Rows: ${JSON.stringify(
            wakeRows.map((row) => ({
              id: row.id,
              reason: row.reason,
              status: row.status,
              error: row.error,
              payload: row.payload,
            })),
          )}`,
        );
      }
      const wakeRun = wake.runId
        ? await db
            .select({ contextSnapshot: heartbeatRuns.contextSnapshot })
            .from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, wake.runId))
            .then((rows) => rows[0] ?? null)
        : null;
      const evidence = {
        wake: {
          id: wake.id,
          status: wake.status,
          error: wake.error,
          reason: wake.reason,
          requestedByActorType: wake.requestedByActorType,
          requestedByActorId: wake.requestedByActorId,
          payload: wake.payload,
        },
        runContextSnapshot: wakeRun?.contextSnapshot ?? null,
      };
      const serialized = JSON.stringify(evidence);
      if (wake.status === "skipped") {
        console.log(
          `children-completed wake skipped for low-trust child: ${JSON.stringify(evidence)}`,
        );
        const nextRead = await request(apps.standardApp).get(
          `/api/issues/${issues.parent.id}/heartbeat-context`,
        );
        expect(
          nextRead.status,
          JSON.stringify(nextRead.body),
        ).toBe(200);
        const nextReadSerialized = JSON.stringify(nextRead.body);
        expect(
          nextReadSerialized.includes(RAW_CHILD_COMMENT_MARKER),
          `S's next-run read must not expose ${RAW_CHILD_COMMENT_MARKER}; wake row: ${serialized}; next read: ${nextReadSerialized}`,
        ).toBe(false);
        return;
      }
      expect(
        serialized.includes(RAW_CHILD_COMMENT_MARKER),
        `children-completed wake for S must not carry ${RAW_CHILD_COMMENT_MARKER}; expected ${LOW_TRUST_QUARANTINED_BODY} or no summary; got wake: ${JSON.stringify(evidence.wake)}; runContextSnapshot: ${JSON.stringify(evidence.runContextSnapshot)}`,
      ).toBe(false);
    });
  },
);
