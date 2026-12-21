import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express from "express";
import request from "supertest";
import { WebSocketServer } from "ws";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  activityLog,
  agentRuntimeState,
  authUsers,
  agentWakeupRequests,
  companyMemberships,
  companySkills,
  companies,
  costEvents,
  createDb,
  documentAnnotationComments,
  documentAnnotationThreads,
  documentRevisions,
  documents,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issueDocuments,
  issues,
  projects,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { headlessChannelsSchemasRoutes } from "../routes/headless-channels-schemas.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

const externalTestDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_LOW_TRUST_TEST_DATABASE_URL");
const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = externalTestDatabaseUrl || embeddedPostgresSupport.supported
  ? describe
  : describe.skip;

if (!externalTestDatabaseUrl && !embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres low-trust quarantine fork tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

type Db = ReturnType<typeof createDb>;
type Fixture = Awaited<ReturnType<typeof seedFixture>>;

function expectNoCanary(value: unknown, ...markers: string[]) {
  const serialized = JSON.stringify(value);
  for (const marker of markers) expect(serialized).not.toContain(marker);
}

async function waitFor(
  condition: () => boolean | Promise<boolean>,
  timeoutMs = 10_000,
  intervalMs = 50,
) {
  const startedAt = Date.now();
  while (Date.now() - startedAt < timeoutMs) {
    if (await condition()) return;
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
  throw new Error("Timed out waiting for condition");
}

async function createControlledGatewayServer() {
  const server = createServer();
  const wss = new WebSocketServer({ server });
  const agentPayloads: Array<Record<string, unknown>> = [];

  wss.on("connection", (socket) => {
    socket.send(
      JSON.stringify({
        type: "event",
        event: "connect.challenge",
        payload: { nonce: "nonce-123" },
      }),
    );
    socket.on("message", (raw) => {
      const text = Buffer.isBuffer(raw) ? raw.toString("utf8") : String(raw);
      const frame = JSON.parse(text) as {
        type: string;
        id: string;
        method: string;
        params?: Record<string, unknown>;
      };
      if (frame.type !== "req") return;
      if (frame.method === "connect") {
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              type: "hello-ok",
              protocol: 3,
              server: { version: "test", connId: "conn-1" },
              features: {
                methods: ["connect", "agent", "agent.wait"],
                events: ["agent"],
              },
              snapshot: { version: 1, ts: Date.now() },
              policy: {
                maxPayload: 1_000_000,
                maxBufferedBytes: 1_000_000,
                tickIntervalMs: 30_000,
              },
            },
          }),
        );
        return;
      }
      if (frame.method === "agent") {
        agentPayloads.push((frame.params ?? {}) as Record<string, unknown>);
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              runId:
                typeof frame.params?.idempotencyKey === "string"
                  ? frame.params.idempotencyKey
                  : `run-${agentPayloads.length}`,
              status: "accepted",
              acceptedAt: Date.now(),
            },
          }),
        );
        return;
      }
      if (frame.method === "agent.wait") {
        socket.send(
          JSON.stringify({
            type: "res",
            id: frame.id,
            ok: true,
            payload: {
              runId: frame.params?.runId,
              status: "ok",
              startedAt: 1,
              endedAt: 2,
            },
          }),
        );
      }
    });
  });

  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const address = server.address();
  if (!address || typeof address === "string") {
    throw new Error("Failed to resolve test server address");
  }
  return {
    url: `ws://127.0.0.1:${address.port}`,
    getAgentPayloads: () => agentPayloads,
    close: async () => {
      await new Promise<void>((resolve) => wss.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function agentActor(
  fixture: Fixture,
  agentId = fixture.agents.lowTrust.id,
): Express.Request["actor"] {
  return {
    type: "agent",
    agentId,
    companyId: fixture.company.id,
    runId:
      agentId === fixture.agents.lowTrust.id
        ? fixture.runs.lowTrust.id
        : fixture.runs.standard.id,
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
  // Mount the headless route before the canonical issue routes so the explicit
  // ?view=thread read reaches the thread view instead of the default issue GET.
  app.use("/api", headlessChannelsSchemasRoutes(db));
  app.use("/api", agentRoutes(db));
  app.use("/api", issueRoutes(db, {} as any));
  app.use(errorHandler);
  return app;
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
      const message = error instanceof Error ? `${error.message} ${String(error.cause ?? "")}` : String(error);
      const isHeartbeatCleanupFkError =
        message.includes("heartbeat_run_events_run_id_heartbeat_runs_id_fk") ||
        message.includes("activity_log_run_id_heartbeat_runs_id_fk") ||
        message.includes("heartbeat_runs_wakeup_request_id_agent_wakeup_requests_id_fk");
      if (!isHeartbeatCleanupFkError || attempt === 9) throw error;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
  }
}

type SeedDocumentFixture = {
  company: typeof companies.$inferSelect;
  agents: {
    lowTrust: typeof agents.$inferSelect;
    standard: typeof agents.$inferSelect;
    cto: typeof agents.$inferSelect;
  };
  issues: {
    reviewRoot: typeof issues.$inferSelect;
    assignedReview: typeof issues.$inferSelect;
  };
  runs: {
    lowTrust: typeof heartbeatRuns.$inferSelect;
    standard: typeof heartbeatRuns.$inferSelect;
  };
};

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

async function seedDocumentWithQuarantinedAnnotation(
  db: Db,
  fixture: SeedDocumentFixture,
  input: {
    key: string;
    title: string;
    body: string;
    selectedText: string;
    annotationBody: string;
  },
) {
  const sourceTrust = {
    preset: LOW_TRUST_REVIEW_PRESET,
    disposition: "quarantined" as const,
    sourceIssueId: fixture.issues.assignedReview.id,
    sourceRunId: fixture.runs.lowTrust.id,
    sourceAgentId: fixture.agents.lowTrust.id,
  };
  const [document] = await db
    .insert(documents)
    .values({
      companyId: fixture.company.id,
      title: input.title,
      latestBody: input.body,
      createdByAgentId: fixture.agents.lowTrust.id,
      updatedByAgentId: fixture.agents.lowTrust.id,
      sourceTrust,
    })
    .returning();
  const [revision] = await db
    .insert(documentRevisions)
    .values({
      companyId: fixture.company.id,
      documentId: document!.id,
      revisionNumber: 1,
      title: input.title,
      body: input.body,
      createdByAgentId: fixture.agents.lowTrust.id,
    })
    .returning();
  await db
    .update(documents)
    .set({ latestRevisionId: revision!.id })
    .where(eq(documents.id, document!.id));
  await db.insert(issueDocuments).values({
    companyId: fixture.company.id,
    issueId: fixture.issues.reviewRoot.id,
    documentId: document!.id,
    key: input.key,
  });
  const [thread] = await db
    .insert(documentAnnotationThreads)
    .values({
      companyId: fixture.company.id,
      issueId: fixture.issues.reviewRoot.id,
      documentId: document!.id,
      documentKey: input.key,
      originalRevisionId: revision!.id,
      originalRevisionNumber: 1,
      currentRevisionId: revision!.id,
      currentRevisionNumber: 1,
      selectedText: input.selectedText,
      prefixText: "",
      suffixText: "",
      normalizedStart: 0,
      normalizedEnd: input.selectedText.length,
      markdownStart: 0,
      markdownEnd: input.selectedText.length,
      anchorSelector: {
        quote: { exact: input.selectedText, prefix: "", suffix: "" },
        position: {
          normalizedStart: 0,
          normalizedEnd: input.selectedText.length,
          markdownStart: 0,
          markdownEnd: input.selectedText.length,
        },
      },
      createdByAgentId: fixture.agents.lowTrust.id,
    })
    .returning();
  // EV-V covers annotation writer stamping. Today's annotation writer does not
  // copy sourceTrust, so seed the quarantined row here as the stored state a
  // fixed writer would leave behind.
  const [comment] = await db
    .insert(documentAnnotationComments)
    .values({
      companyId: fixture.company.id,
      threadId: thread!.id,
      issueId: fixture.issues.reviewRoot.id,
      documentId: document!.id,
      body: input.annotationBody,
      authorType: "agent",
      authorAgentId: fixture.agents.lowTrust.id,
      createdByRunId: fixture.runs.lowTrust.id,
      sourceTrust,
    })
    .returning();
  return { document: document!, revision: revision!, thread: thread!, comment: comment! };
}

async function seedFixture(db: Db) {
  const nonce = randomUUID().slice(0, 8);
  const [company] = await db
    .insert(companies)
    .values({
      name: `Low trust quarantine ${nonce}`,
      issuePrefix: uniqueIssuePrefix("LQ"),
      defaultResponsibleUserId: "board-user",
    })
    .returning();
  await db.insert(authUsers).values({
    id: "board-user",
    name: "Owner",
    email: "owner@example.test",
    createdAt: new Date(),
    updatedAt: new Date(),
  }).onConflictDoNothing();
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
      name: `Review project ${nonce}`,
      status: "in_progress",
    })
    .returning();
  const [cto] = await db
    .insert(agents)
    .values({
      companyId: company!.id,
      name: "CTO",
      role: "cto",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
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
  const [reviewRoot] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: project!.id,
      title: "Review root task",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: cto!.id,
      responsibleUserId: "board-user",
    })
    .returning();
  const [assignedReview] = await db
    .insert(issues)
    .values({
      companyId: company!.id,
      projectId: project!.id,
      parentId: reviewRoot!.id,
      title: "Assigned low-trust review",
      status: "in_progress",
      priority: "medium",
      responsibleUserId: "board-user",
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
            projectIds: [project!.id],
            rootIssueId: reviewRoot!.id,
            issueIds: [reviewRoot!.id, assignedReview!.id],
            allowedAgentIds: [standard!.id],
          },
        },
      },
    })
    .returning();
  await db
    .update(issues)
    .set({ assigneeAgentId: lowTrust!.id })
    .where(eq(issues.id, assignedReview!.id));
  assignedReview!.assigneeAgentId = lowTrust!.id;

  const executionPolicy = {
    authorizationPolicy: {
      trustBoundary: (lowTrust!.permissions as any).authorizationPolicy.trustBoundary,
    },
  };
  const [lowTrustRun] = await db
    .insert(heartbeatRuns)
    .values({
      companyId: company!.id,
      agentId: lowTrust!.id,
      status: "running",
      contextSnapshot: {
        issueId: assignedReview!.id,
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
      contextSnapshot: { issueId: assignedReview!.id },
    })
    .returning();
  await db
    .update(issues)
    .set({
      checkoutRunId: lowTrustRun!.id,
      executionRunId: lowTrustRun!.id,
      executionPolicy,
    })
    .where(eq(issues.id, assignedReview!.id));
  assignedReview!.checkoutRunId = lowTrustRun!.id;
  assignedReview!.executionRunId = lowTrustRun!.id;
  assignedReview!.executionPolicy = executionPolicy;

  const seedState: SeedDocumentFixture = {
    company: company!,
    agents: { lowTrust: lowTrust!, standard: standard!, cto: cto! },
    issues: { reviewRoot: reviewRoot!, assignedReview: assignedReview! },
    runs: { lowTrust: lowTrustRun!, standard: standardRun! },
  };
  const planAnnotation = await seedDocumentWithQuarantinedAnnotation(db, seedState, {
    key: "plan",
    title: "Plan",
    body: "Plan body with QPROBE-ANN-71 anchor text",
    selectedText: "QPROBE-ANN-71 plan anchor",
    annotationBody: "QPROBE-ANN-71 plan annotation body",
  });
  const specAnnotation = await seedDocumentWithQuarantinedAnnotation(db, seedState, {
    key: "spec",
    title: "Spec",
    body: "Spec body with QPROBE-ANN-71 anchor text",
    selectedText: "QPROBE-ANN-71 spec anchor",
    annotationBody: "QPROBE-ANN-71 spec annotation body",
  });

  // A low-trust writer cannot post directly onto the standard-trust root task;
  // seed its quarantined comment on reviewRoot as the stored state a low-trust
  // output writer leaves on a higher-trust task.
  const [reviewRootComment] = await db
    .insert(issueComments)
    .values({
      companyId: company!.id,
      issueId: reviewRoot!.id,
      authorAgentId: lowTrust!.id,
      authorType: "agent",
      createdByRunId: lowTrustRun!.id,
      body: "QPROBE-THREAD-71 low-trust comment on review root",
      sourceTrust: {
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
        sourceIssueId: assignedReview!.id,
        sourceRunId: lowTrustRun!.id,
        sourceAgentId: lowTrust!.id,
      },
    })
    .returning();

  return {
    company: company!,
    project: project!,
    agents: { lowTrust: lowTrust!, standard: standard!, cto: cto! },
    issues: { reviewRoot: reviewRoot!, assignedReview: assignedReview! },
    runs: { lowTrust: lowTrustRun!, standard: standardRun! },
    comments: { reviewRoot: reviewRootComment! },
    annotations: { plan: planAnnotation, spec: specAnnotation },
  };
}

async function createLowTrustOrdinaryComment(
  db: Db,
  fixture: Fixture,
  body = "QPROBE-STAMP-71 ordinary low-trust comment",
) {
  const lowTrustApp = createApp(db, agentActor(fixture));
  const created = await request(lowTrustApp)
    .post(`/api/issues/${fixture.issues.assignedReview.id}/comments`)
    .send({ body });
  expect(created.status, JSON.stringify(created.body)).toBe(201);
  return created.body as { id: string; body: string; sourceTrust?: unknown };
}

describeEmbeddedPostgres(
  "low-trust quarantine in headless thread view and review contexts",
  () => {
    let db!: Db;
    let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

    beforeAll(async () => {
      if (!externalTestDatabaseUrl) {
        tempDb = await startEmbeddedPostgresTestDatabase(
          "paperclip-low-trust-quarantine-thread-review-context-",
        );
      }
      db = createDb(externalTestDatabaseUrl ?? tempDb!.connectionString);
    }, 20_000);

    afterEach(async () => {
      await drainHeartbeatRunsToQuiescence(db, heartbeatService(db));
      await db.delete(documentAnnotationComments);
      await db.delete(documentAnnotationThreads);
      await db.delete(issueDocuments);
      await db.delete(documentRevisions);
      await db.delete(documents);
      await db.delete(issueComments);
      await deleteHeartbeatRunsAndWakeupsAfterActivityLogDrains(db);
      await db.delete(issues);
      await db.delete(agentRuntimeState);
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

    it("control: board reads raw thread and review-context text, and a low-trust ordinary comment is quarantined", async () => {
      const fixture = await seedFixture(db);
      const created = await createLowTrustOrdinaryComment(db, fixture);
      expect(created.body).toContain("QPROBE-STAMP-71");
      expect(created.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
      });
      const [storedComment] = await db
        .select({ sourceTrust: issueComments.sourceTrust })
        .from(issueComments)
        .where(eq(issueComments.id, created.id));
      expect(storedComment?.sourceTrust).toMatchObject({
        preset: LOW_TRUST_REVIEW_PRESET,
        disposition: "quarantined",
      });

      const board = createApp(db, boardActor(fixture));
      const boardThread = await request(board)
        .get(`/api/issues/${fixture.issues.reviewRoot.id}`)
        .query({ view: "thread" });
      expect(boardThread.status, JSON.stringify(boardThread.body)).toBe(200);
      expect(JSON.stringify(boardThread.body)).toContain("QPROBE-THREAD-71");

      const boardContext = await request(board)
        .get(`/api/issues/${fixture.issues.reviewRoot.id}/heartbeat-context`)
        .query({ wakeCommentId: fixture.comments.reviewRoot.id });
      expect(boardContext.status, JSON.stringify(boardContext.body)).toBe(200);
      expect(boardContext.body.planReviewContext).toBeTruthy();
      expect(boardContext.body.documentReviewContext).toBeTruthy();
      expect(JSON.stringify(boardContext.body.planReviewContext)).toContain("QPROBE-ANN-71");
      expect(JSON.stringify(boardContext.body.documentReviewContext)).toContain("QPROBE-ANN-71");
    }, 60_000);

    it("RED: a standard agent's ?view=thread read has no quarantined low-trust comment text", async () => {
      const fixture = await seedFixture(db);

      const standard = createApp(db, agentActor(fixture, fixture.agents.standard.id));
      const res = await request(standard)
        .get(`/api/issues/${fixture.issues.reviewRoot.id}`)
        .query({ view: "thread" });
      expect(res.status, JSON.stringify(res.body)).toBe(200);
      expect(JSON.stringify(res.body)).not.toContain("QPROBE-THREAD-71");
    }, 60_000);

    it("RED: a standard agent's heartbeat-context planReviewContext and documentReviewContext have no quarantined low-trust annotation text", async () => {
      const fixture = await seedFixture(db);

      const standard = createApp(db, agentActor(fixture, fixture.agents.standard.id));
      const res = await request(standard)
        .get(`/api/issues/${fixture.issues.reviewRoot.id}/heartbeat-context`)
        .query({ wakeCommentId: fixture.comments.reviewRoot.id });
      expect(res.status, JSON.stringify(res.body)).toBe(200);
      expect(res.body.planReviewContext).toBeTruthy();
      expect(res.body.documentReviewContext).toBeTruthy();
      expectNoCanary(
        {
          planReviewContext: res.body.planReviewContext,
          documentReviewContext: res.body.documentReviewContext,
        },
        "QPROBE-ANN-71",
      );
    }, 60_000);

    it("RED: a standard agent's stored wake context has no quarantined low-trust annotation text", async () => {
      const fixture = await seedFixture(db);
      const gateway = await createControlledGatewayServer();
      const heartbeat = heartbeatService(db, {
        runtimeEnv: {
          ...process.env,
          PAPERCLIP_IN_WORKTREE: "false",
          PAPERCLIP_DATABASE_RESTORE_IN_PROGRESS: "false",
          PAPERCLIP_RESTORE_IN_PROGRESS: "false",
        },
      });
      try {
        await db
          .update(heartbeatRuns)
          .set({
            status: "succeeded",
            finishedAt: new Date("2026-05-14T12:02:00.000Z"),
            updatedAt: new Date(),
          })
          .where(eq(heartbeatRuns.id, fixture.runs.standard.id));
        await db
          .update(agents)
          .set({
            status: "idle",
            adapterType: "openclaw_gateway",
            adapterConfig: {
              url: gateway.url,
              headers: { "x-openclaw-token": "gateway-token" },
              payloadTemplate: { message: "wake now" },
              waitTimeoutMs: 2_000,
            },
            runtimeConfig: { heartbeat: { wakeOnDemand: true } },
          })
          .where(eq(agents.id, fixture.agents.standard.id));

        const run = await heartbeat.wakeup(fixture.agents.standard.id, {
          source: "automation",
          triggerDetail: "system",
          reason: "issue_commented",
          payload: {
            issueId: fixture.issues.reviewRoot.id,
            commentId: fixture.comments.reviewRoot.id,
          },
          contextSnapshot: {
            issueId: fixture.issues.reviewRoot.id,
            taskId: fixture.issues.reviewRoot.id,
            wakeCommentId: fixture.comments.reviewRoot.id,
            wakeCommentIds: [fixture.comments.reviewRoot.id],
            wakeReason: "issue_commented",
          },
          requestedByActorType: "system",
          requestedByActorId: null,
        });
        expect(run).not.toBeNull();
        await waitFor(() => gateway.getAgentPayloads().length === 1, 30_000);
        const storedWake = await db
          .select({ contextSnapshot: heartbeatRuns.contextSnapshot })
          .from(heartbeatRuns)
          .where(eq(heartbeatRuns.id, run!.id))
          .then((rows) => {
            const context = rows[0]?.contextSnapshot as Record<string, unknown> | null;
            return context?.paperclipWake ?? null;
          });
        expect(storedWake).toBeTruthy();
        expectNoCanary(
          {
            storedWake,
            gatewayPayload: gateway.getAgentPayloads()[0] ?? null,
          },
          "QPROBE-ANN-71",
        );
      } finally {
        await gateway.close();
      }
    }, 120_000);
  },
);
