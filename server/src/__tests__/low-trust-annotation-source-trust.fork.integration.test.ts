import { randomUUID } from "node:crypto";
import express from "express";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  documentAnnotationComments,
  documentAnnotationThreads,
  documentRevisions,
  documents,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueDocuments,
  issueReferenceMentions,
  issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { LOW_TRUST_QUARANTINED_BODY } from "../services/source-trust.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";
import {
  describeEmbeddedPostgres,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

type Db = ReturnType<typeof createDb>;

type Fixture = Awaited<ReturnType<typeof seedFixture>>;

function createApp(db: Db, actor: Express.Request["actor"]) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = actor;
    next();
  });
  app.use("/api", issueRoutes(db, {} as never));
  app.use(errorHandler);
  return app;
}

function agentActor(
  fixture: Fixture,
  kind: "low_trust" | "standard",
): Express.Request["actor"] {
  return {
    type: "agent",
    agentId:
      kind === "low_trust"
        ? fixture.lowTrustAgent.id
        : fixture.standardAgent.id,
    companyId: fixture.companyId,
    runId:
      kind === "low_trust" ? fixture.lowTrustRun.id : fixture.standardRun.id,
    source: "agent_jwt",
  };
}

function boardActor(fixture: Fixture): Express.Request["actor"] {
  return {
    type: "board",
    userId: fixture.boardUserId,
    companyIds: [fixture.companyId],
    memberships: [
      {
        companyId: fixture.companyId,
        membershipRole: "owner",
        status: "active",
      },
    ],
    isInstanceAdmin: true,
    source: "local_implicit",
  };
}

async function seedFixture(db: Db) {
  const nonce = randomUUID().slice(0, 8);
  const companyId = randomUUID();
  const boardUserId = `board-${nonce}`;
  const issueId = randomUUID();

  await db.insert(authUsers).values({
    id: boardUserId,
    name: "Owner",
    email: `${boardUserId}@fixture.invalid`,
    createdAt: new Date(),
    updatedAt: new Date(),
  });
  const [company] = await db
    .insert(companies)
    .values({
      id: companyId,
      name: `Annotation source trust ${nonce}`,
      issuePrefix: uniqueIssuePrefix("AN"),
      defaultResponsibleUserId: boardUserId,
    })
    .returning();
  await db.insert(companyMemberships).values({
    companyId,
    principalType: "user",
    principalId: boardUserId,
    membershipRole: "owner",
    status: "active",
  });

  const trustBoundary = {
    mode: LOW_TRUST_REVIEW_PRESET,
    companyId,
    rootIssueId: issueId,
    issueIds: [issueId],
  };

  const [lowTrustAgent] = await db
    .insert(agents)
    .values({
      companyId,
      name: `Low-trust annotation writer ${nonce}`,
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: false } },
      permissions: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        authorizationPolicy: { trustBoundary },
      },
    })
    .returning();
  const [standardAgent] = await db
    .insert(agents)
    .values({
      companyId,
      name: `Standard annotation reader ${nonce}`,
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: false } },
      permissions: {},
    })
    .returning();

  const [issue] = await db
    .insert(issues)
    .values({
      id: issueId,
      companyId,
      identifier: `${company!.issuePrefix}-1`,
      title: "Annotation source-trust probe",
      description: "Made-up data for the annotation source-trust probe.",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: lowTrustAgent!.id,
      responsibleUserId: boardUserId,
    })
    .returning();

  const [lowTrustRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId,
      agentId: lowTrustAgent!.id,
      status: "running",
      contextSnapshot: {
        issueId,
        executionPolicy: {
          authorizationPolicy: { trustBoundary },
        },
      },
    })
    .returning();
  const [standardRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId,
      agentId: standardAgent!.id,
      status: "running",
      contextSnapshot: { issueId },
    })
    .returning();

  await db
    .update(issues)
    .set({
      checkoutRunId: lowTrustRun!.id,
      executionRunId: lowTrustRun!.id,
    })
    .where(eq(issues.id, issueId));

  return {
    companyId,
    boardUserId,
    issue: issue!,
    lowTrustAgent: lowTrustAgent!,
    standardAgent: standardAgent!,
    lowTrustRun: lowTrustRun!,
    standardRun: standardRun!,
  };
}

async function createDocumentAndAnnotationThread(db: Db, fixture: Fixture) {
  const board = createApp(db, boardActor(fixture));
  const documentResponse = await request(board)
    .put(`/api/issues/${fixture.issue.id}/documents/plan`)
    .send({
      title: "Plan",
      format: "markdown",
      body: "Alpha selected text omega",
    });
  expect(documentResponse.status, JSON.stringify(documentResponse.body)).toBe(
    201,
  );
  const document = documentResponse.body as {
    latestRevisionId: string;
    latestRevisionNumber: number;
  };

  const threadResponse = await request(board)
    .post(`/api/issues/${fixture.issue.id}/documents/plan/annotations`)
    .send({
      baseRevisionId: document.latestRevisionId,
      baseRevisionNumber: document.latestRevisionNumber,
      selector: {
        quote: { exact: "selected text", prefix: "Alpha ", suffix: " omega" },
        position: {
          normalizedStart: 6,
          normalizedEnd: 19,
          markdownStart: 6,
          markdownEnd: 19,
        },
      },
      body: "Thread opener: review the selected text.",
    });
  expect(threadResponse.status, JSON.stringify(threadResponse.body)).toBe(201);

  return threadResponse.body as { id: string; documentId: string };
}

async function addLowTrustAnnotationThreadComment(db: Db, fixture: Fixture) {
  const thread = await createDocumentAndAnnotationThread(db, fixture);
  const lowTrust = createApp(db, agentActor(fixture, "low_trust"));
  const commentResponse = await request(lowTrust)
    .post(
      `/api/issues/${fixture.issue.id}/documents/plan/annotations/${thread.id}/comments`,
    )
    .send({ body: "QPROBE-ANN-7" });
  expect(commentResponse.status, JSON.stringify(commentResponse.body)).toBe(
    201,
  );
  return { thread, comment: commentResponse.body as { id: string } };
}

describeEmbeddedPostgres(
  "low-trust annotation comment source trust",
  () => {
    const ctx = useEmbeddedPostgres(
      "paperclip-low-trust-annotation-source-trust-",
      {
        resetEach: async (db) => {
          await db.delete(documentAnnotationComments);
          await db.delete(documentAnnotationThreads);
          await db.delete(issueDocuments);
          await db.delete(documentRevisions);
          await db.delete(documents);
          await db.delete(issueComments);
          await db.delete(issueReferenceMentions);
          await db.delete(activityLog);
          await db.delete(heartbeatRunEvents);
          await db.delete(heartbeatRuns);
          await db.delete(agentWakeupRequests);
          await db.delete(issues);
          await db.delete(agents);
          await db.delete(companyMemberships);
          await db.delete(authUsers);
          await db.delete(companies);
        },
      },
    );

    it("CONTROL: low-trust agent L's ordinary issue comment on task T is stamped quarantined", async () => {
      const fixture = await seedFixture(ctx.db);
      const lowTrust = createApp(ctx.db, agentActor(fixture, "low_trust"));

      const response = await request(lowTrust)
        .post(`/api/issues/${fixture.issue.id}/comments`)
        .send({ body: "QPROBE-ISSUE-7" });
      expect(response.status, JSON.stringify(response.body)).toBe(201);

      const stored = await ctx.db
        .select({ sourceTrust: issueComments.sourceTrust })
        .from(issueComments)
        .where(eq(issueComments.id, response.body.id))
        .then((rows) => rows[0] ?? null);
      expect(stored?.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
        sourceIssueId: fixture.issue.id,
        sourceRunId: fixture.lowTrustRun.id,
        sourceAgentId: fixture.lowTrustAgent.id,
      });
    });

    it("RED: the stored low-trust annotation thread comment's source_trust is quarantined", async () => {
      const fixture = await seedFixture(ctx.db);
      const { thread, comment } = await addLowTrustAnnotationThreadComment(
        ctx.db,
        fixture,
      );

      const stored = await ctx.db
        .select({
          sourceTrust: documentAnnotationComments.sourceTrust,
          body: documentAnnotationComments.body,
        })
        .from(documentAnnotationComments)
        .where(
          and(
            eq(documentAnnotationComments.id, comment.id),
            eq(documentAnnotationComments.threadId, thread.id),
            eq(
              documentAnnotationComments.authorAgentId,
              fixture.lowTrustAgent.id,
            ),
          ),
        )
        .then((rows) => rows[0] ?? null);
      expect(stored?.body).toBe("QPROBE-ANN-7");
      expect(stored?.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
        sourceIssueId: fixture.issue.id,
        sourceRunId: fixture.lowTrustRun.id,
        sourceAgentId: fixture.lowTrustAgent.id,
      });
    });

    it("RED: a standard agent S's GET of the document annotations does not contain QPROBE-ANN-7", async () => {
      const fixture = await seedFixture(ctx.db);
      await addLowTrustAnnotationThreadComment(ctx.db, fixture);
      const standard = createApp(ctx.db, agentActor(fixture, "standard"));

      const response = await request(standard)
        .get(
          `/api/issues/${fixture.issue.id}/documents/plan/annotations`,
        )
        .query({ includeComments: "true" });
      expect(response.status, JSON.stringify(response.body)).toBe(200);

      expect(JSON.stringify(response.body)).not.toContain("QPROBE-ANN-7");
      const comments = (
        response.body as Array<{
          comments?: Array<{ authorAgentId?: string; body?: string }>;
        }>
      ).flatMap((entry) => entry.comments ?? []);
      const lowTrustComment = comments.find(
        (entry) => entry.authorAgentId === fixture.lowTrustAgent.id,
      );
      expect(lowTrustComment?.body).toBe(LOW_TRUST_QUARANTINED_BODY);
    });

    it("L reads its own quarantined annotation raw, and the board stays raw", async () => {
      const fixture = await seedFixture(ctx.db);
      await addLowTrustAnnotationThreadComment(ctx.db, fixture);
      const lowTrust = createApp(ctx.db, agentActor(fixture, "low_trust"));

      const ownRead = await request(lowTrust)
        .get(`/api/issues/${fixture.issue.id}/documents/plan/annotations`)
        .query({ includeComments: "true" });
      expect(ownRead.status, JSON.stringify(ownRead.body)).toBe(200);
      expect(JSON.stringify(ownRead.body)).toContain("QPROBE-ANN-7");
      const ownComments = (
        ownRead.body as Array<{
          comments?: Array<{ authorAgentId?: string; body?: string }>;
        }>
      ).flatMap((entry) => entry.comments ?? []);
      expect(
        ownComments.find(
          (entry) => entry.authorAgentId === fixture.lowTrustAgent.id,
        )?.body,
      ).toBe("QPROBE-ANN-7");

      const board = createApp(ctx.db, boardActor(fixture));
      const boardRead = await request(board)
        .get(`/api/issues/${fixture.issue.id}/documents/plan/annotations`)
        .query({ includeComments: "true" });
      expect(boardRead.status, JSON.stringify(boardRead.body)).toBe(200);
      expect(JSON.stringify(boardRead.body)).toContain("QPROBE-ANN-7");
    });

    it("a standard agent's own annotation stays raw for that standard agent", async () => {
      const fixture = await seedFixture(ctx.db);
      const thread = await createDocumentAndAnnotationThread(ctx.db, fixture);
      await ctx.db
        .update(issues)
        .set({
          assigneeAgentId: fixture.standardAgent.id,
          checkoutRunId: fixture.standardRun.id,
          executionRunId: fixture.standardRun.id,
        })
        .where(eq(issues.id, fixture.issue.id));
      const standard = createApp(ctx.db, agentActor(fixture, "standard"));

      const created = await request(standard)
        .post(
          `/api/issues/${fixture.issue.id}/documents/plan/annotations/${thread.id}/comments`,
        )
        .send({ body: "QPROBE-STD-7" });
      expect(created.status, JSON.stringify(created.body)).toBe(201);

      const stored = await ctx.db
        .select({ sourceTrust: documentAnnotationComments.sourceTrust })
        .from(documentAnnotationComments)
        .where(eq(documentAnnotationComments.id, created.body.id))
        .then((rows) => rows[0] ?? null);
      expect(stored?.sourceTrust).toBeNull();

      const read = await request(standard)
        .get(`/api/issues/${fixture.issue.id}/documents/plan/annotations`)
        .query({ includeComments: "true" });
      expect(read.status, JSON.stringify(read.body)).toBe(200);
      expect(JSON.stringify(read.body)).toContain("QPROBE-STD-7");
      const standardComments = (
        read.body as Array<{
          comments?: Array<{ authorAgentId?: string; body?: string }>;
        }>
      ).flatMap((entry) => entry.comments ?? []);
      expect(
        standardComments.find(
          (entry) => entry.authorAgentId === fixture.standardAgent.id,
        )?.body,
      ).toBe("QPROBE-STD-7");
    });

    it("an annotation stored before this change with source_trust null behaves as today", async () => {
      const fixture = await seedFixture(ctx.db);
      const thread = await createDocumentAndAnnotationThread(ctx.db, fixture);
      await ctx.db.insert(documentAnnotationComments).values({
        companyId: fixture.companyId,
        threadId: thread.id,
        issueId: fixture.issue.id,
        documentId: thread.documentId,
        body: "QPROBE-ANN-OLD-7",
        authorType: "agent",
        authorAgentId: fixture.lowTrustAgent.id,
        authorUserId: null,
        createdByRunId: fixture.lowTrustRun.id,
        sourceTrust: null,
      });

      const standard = createApp(ctx.db, agentActor(fixture, "standard"));
      const read = await request(standard)
        .get(`/api/issues/${fixture.issue.id}/documents/plan/annotations`)
        .query({ includeComments: "true" });
      expect(read.status, JSON.stringify(read.body)).toBe(200);
      expect(JSON.stringify(read.body)).toContain("QPROBE-ANN-OLD-7");
      const comments = (
        read.body as Array<{
          comments?: Array<{ authorAgentId?: string; body?: string }>;
        }>
      ).flatMap((entry) => entry.comments ?? []);
      expect(
        comments.find(
          (entry) => entry.authorAgentId === fixture.lowTrustAgent.id,
        )?.body,
      ).toBe("QPROBE-ANN-OLD-7");
    });
  },
);
