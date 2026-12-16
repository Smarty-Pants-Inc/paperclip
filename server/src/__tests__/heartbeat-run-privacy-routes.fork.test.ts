import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { SHOWN_RUN_FIELDS } from "../services/cloud-support-session.js";

// Lets the test mark a run as having used Google Workspace; every other lookup is the real one.
const googleRunIds = vi.hoisted(() => new Set<string>());
vi.mock("../services/tool-access/connections/google-content-retention.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/tool-access/connections/google-content-retention.js")>();
  return {
    ...actual,
    runsThatUsedGoogleWorkspace: async (...args: Parameters<typeof actual.runsThatUsedGoogleWorkspace>) => {
      const found = await actual.runsThatUsedGoogleWorkspace(...args);
      for (const id of args[2]) if (googleRunIds.has(id)) found.add(id);
      return found;
    },
  };
});
import { activityRoutes } from "../routes/activity.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

// Fork guard: the comment-linked run read (`requestCommentIds`) gets the same support-session
// projection as every other `/issues/:id/runs` branch.
describeEmbeddedPostgres("heartbeat run privacy routes (fork)", { concurrent: false }, () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-run-privacy-routes-fork-");
    db = createDb(tempDb.connectionString);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  function createBoardApp(companyId: string, userId: string, actorOverrides: Partial<Express.Request["actor"]> = {}) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: false, ...actorOverrides };
      next();
    });
    app.use("/api", activityRoutes(db));
    app.use(errorHandler);
    return app;
  }

  it("gives a support session only metadata for a Google Workspace run read through its request comment", async () => {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const userId = `owner-${randomUUID()}`;
    const issueId = randomUUID();
    const runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Run Privacy Fork", issuePrefix: "RPF", requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: userId, name: "Owner user", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, identifier: "RPF-1", title: "Inbox triage", status: "in_progress",
      responsibleUserId: userId, assigneeAgentId: agentId });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorUserId: userId, body: "Please triage" }).returning();
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, scopeKind: "issue", issueId, invocationSource: "assignment", status: "failed", errorCode: "native_provider_model_rejected", error: "Reply to the bank",
      startedAt: new Date("2026-07-31T12:00:00.000Z"), finishedAt: new Date("2026-07-31T12:01:00.000Z"),
      responsibleUserId: userId, resultJson: { summary: "Read the confidential email" },
      contextSnapshot: { issueId, wakeCommentId: comment!.id },
    });
    googleRunIds.add(runId);
    try {
      const admin = { source: "cloud_tenant" as const, isInstanceAdmin: true };
      const path = `/api/issues/${issueId}/runs?requestCommentIds=${comment!.id}`;
      const full = await request(createBoardApp(companyId, userId, admin)).get(path);
      expect(full.status).toBe(200);
      expect(full.body.map((run: { runId: string }) => run.runId)).toEqual([runId]);
      expect(JSON.stringify(full.body)).toContain("Reply to the bank");
      expect(Object.keys(full.body[0]).filter((field) => !SHOWN_RUN_FIELDS.has(field) && field !== "execution")).not.toEqual([]);

      const shown = await request(createBoardApp(companyId, userId, { ...admin, supportSession: true })).get(path);
      expect(shown.status).toBe(200);
      // The run stays visible, so support can see that it happened, but nothing outside the shown fields.
      expect(shown.body.map((run: { runId: string }) => run.runId)).toEqual([runId]);
      expect(JSON.stringify(shown.body)).not.toContain("Reply to the bank");
      expect(JSON.stringify(shown.body)).not.toContain("Read the confidential email");
      expect(Object.keys(shown.body[0]).filter((field) => !SHOWN_RUN_FIELDS.has(field) && field !== "execution")).toEqual([]);
    } finally {
      googleRunIds.clear();
    }
  });
});
