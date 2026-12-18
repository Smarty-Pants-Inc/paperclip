// Fork guards for heartbeat-run-privacy-routes.test.ts, which we do not edit.
//
// 1. The comment-linked run read (`requestCommentIds`) gets the same support-session
//    projection as every other `/issues/:id/runs` branch.
// 2. Fork decision (#2174): `nativeAnswerCompletions` (the transcript item ids and
//    times of a run's saved answers) is a run field that a Paperclip support
//    session does not see for a run that used Google Workspace. It is deliberately
//    left out of SHOWN_RUN_FIELDS, so upstream's "has a decision for every field"
//    check names it as undecided; this file records the decision instead, on every
//    route that check reads run rows from, plus the other views of a task's runs
//    and the chat bootstrap, which carries the same run rows.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentRuntimeState,
  agentTaskSessions,
  activityLog,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
  nativeRunFinalizations,
  toolApplications,
  toolConnections,
  toolInvocations,
} from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";

import { activityRoutes } from "../routes/activity.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { SHOWN_RUN_FIELDS } from "../services/cloud-support-session.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";

const FIELD = "nativeAnswerCompletions";

/** Every value of `FIELD` anywhere in a response body. */
function fieldValues(body: unknown): unknown[] {
  const found: unknown[] = [];
  const walk = (value: unknown) => {
    if (Array.isArray(value)) value.forEach(walk);
    else if (value && typeof value === "object") {
      for (const [key, inner] of Object.entries(value)) {
        if (key === FIELD) found.push(inner);
        walk(inner);
      }
    }
  };
  walk(body);
  return found;
}

const externalDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_RUN_LOG_PRIVACY_TEST_DATABASE_URL");
const embeddedPostgresSupport = externalDatabaseUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("heartbeat run privacy routes (fork)", { concurrent: false }, () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const previousPrivacyMode = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;

  beforeAll(async () => {
    if (!externalDatabaseUrl) tempDb = await startEmbeddedPostgresTestDatabase("paperclip-run-privacy-routes-fork-");
    db = createDb(externalDatabaseUrl ?? tempDb!.connectionString);
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
  }, 120_000);

  afterEach(async () => {
    await db.delete(toolInvocations);
    await db.delete(toolConnections);
    await db.delete(toolApplications);
    await db.delete(activityLog);
    await db.delete(heartbeatRunEvents);
    await db.delete(issueComments);
    await db.delete(agentRuntimeState);
    await db.delete(agentTaskSessions);
    await db.delete(nativeRunFinalizations);
    await db.update(issues).set({ executionRunId: null });
    await db.delete(heartbeatRuns);
    await db.delete(issues);
    await db.delete(agents);
    await db.delete(companyMemberships);
    await db.delete(companies);
    await db.delete(authUsers);
  });

  afterAll(async () => {
    if (previousPrivacyMode === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previousPrivacyMode;
    await tempDb?.cleanup();
    if (externalDatabaseUrl) await db.$client.end({ timeout: 1 });
  });

  /** The run called a tool through a Google Workspace connection, as the real lookup reads it. */
  async function markRunUsedGoogleWorkspace(companyId: string, runId: string) {
    const [application] = await db.insert(toolApplications).values({ companyId, name: "Gmail", type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Gmail",
      uid: randomUUID(), transport: "mcp_remote", status: "active", config: { oauth: { connectorProfile: "gmail.draft" } } }).returning();
    await db.insert(toolInvocations).values({ companyId, connectionId: connection!.id, runId, toolName: "read_message", status: "succeeded" });
  }

  /** Upstream's fixture, cut to one owner, one private task and one native run with a saved answer. */
  async function seedFixture() {
    const companyId = randomUUID();
    const ownerAgentId = randomUUID();
    const ownerUserId = `owner-${randomUUID()}`;
    const issueId = randomUUID();
    const runId = randomUUID();
    const answerCommentId = randomUUID();
    const requestCommentId = randomUUID();

    await db.insert(companies).values({ id: companyId, name: "Run Privacy", issuePrefix: "RPF", requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: ownerUserId, name: "Owner user", email: `${ownerUserId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: ownerUserId, status: "active",
      membershipRole: "operator" });
    await db.insert(agents).values({ id: ownerAgentId, companyId, name: "Owner", role: "engineer", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, identifier: "RPF-1", title: "Confidential email triage",
      description: "private@example.test", visibility: "private", privacyRootIssueId: issueId, status: "in_progress",
      responsibleUserId: ownerUserId, assigneeAgentId: ownerAgentId });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId: ownerAgentId, scopeKind: "issue", issueId, invocationSource: "assignment", status: "running",
      runtimeMode: "native", startedAt: new Date("2026-07-31T12:00:00.000Z"),
      usageJson: { inputTokens: 11, cachedInputTokens: 2, outputTokens: 7 },
      // A comment the agent saved during the run and the presentation decision reused: an answer whose end is its save time.
      resultJson: { summary: "Read the confidential email", presentationDecision: { chosenSource: "existing_issue_comment", commentId: answerCommentId } },
      contextSnapshot: { issueId, title: "Confidential email triage", wakeCommentId: requestCommentId },
    });
    await db.insert(issueComments).values({ id: answerCommentId, companyId, issueId, authorAgentId: ownerAgentId, createdByRunId: runId,
      body: "Here is the reply to the bank" });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    // The session and state rows the upstream decision check reads, pointing at the run.
    await db.insert(agentTaskSessions).values({ companyId, agentId: ownerAgentId, adapterType: "codex_local", taskKey: issueId, lastRunId: runId });
    await db.insert(agentRuntimeState).values({ companyId, agentId: ownerAgentId, adapterType: "codex_local", lastRunId: runId })
      .onConflictDoUpdate({ target: agentRuntimeState.agentId, set: { lastRunId: runId } });

    return { companyId, ownerAgentId, ownerUserId, issueId, runId, answerCommentId, requestCommentId };
  }

  function createBoardApp(companyId: string, userId: string, actorOverrides: Partial<Express.Request["actor"]> = {}) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: false, ...actorOverrides };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use("/api", activityRoutes(db));
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    return app;
  }

  type F = Awaited<ReturnType<typeof seedFixture>>;
  // Every route upstream's "has a decision for every field" check reads run rows from, the other
  // views of the task's runs, and the chat bootstrap, which carries the same run rows.
  const routes = (f: F) => ({
    runs: `/api/issues/${f.issueId}/runs`,
    recentRuns: `/api/issues/${f.issueId}/runs?view=recent`,
    selectedRuns: `/api/issues/${f.issueId}/runs?runIds=${f.runId}`,
    requestedRuns: `/api/issues/${f.issueId}/runs?requestCommentIds=${f.requestCommentId}`,
    liveRuns: `/api/issues/${f.issueId}/live-runs`,
    activeRun: `/api/issues/${f.issueId}/active-run`,
    companyLiveRuns: `/api/companies/${f.companyId}/live-runs`,
    runtimeState: `/api/agents/${f.ownerAgentId}/runtime-state`,
    taskSessions: `/api/agents/${f.ownerAgentId}/task-sessions`,
    chatBootstrap: `/api/issues/${f.issueId}/chat-bootstrap`,
    companyChatBootstrap: `/api/companies/${f.companyId}/issues/chat-bootstrap?ids=${f.issueId}`,
  });
  // The routes whose run rows carry the field at all (activity.ts runProjectionRestColumns).
  const carrying = new Set(["runs", "recentRuns", "selectedRuns", "requestedRuns", "chatBootstrap", "companyChatBootstrap"]);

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
    await markRunUsedGoogleWorkspace(companyId, runId);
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
  });

  it("does not list nativeAnswerCompletions among the fields a support session is shown", () => {
    expect(SHOWN_RUN_FIELDS.has(FIELD)).toBe(false);
  });

  it("gives the owner a run's answer completions and a support session none, on every run route", async () => {
    const f = await seedFixture();
    await markRunUsedGoogleWorkspace(f.companyId, f.runId);
    const admin = { source: "cloud_tenant" as const, isInstanceAdmin: true };
    const support = createBoardApp(f.companyId, f.ownerUserId, { ...admin, supportSession: true });
    const owner = createBoardApp(f.companyId, f.ownerUserId, admin);
    for (const [name, path] of Object.entries(routes(f))) {
      const shown = await request(support).get(path);
      const full = await request(owner).get(path);
      expect([shown.status, full.status], `${name}: ${JSON.stringify(shown.body)}`).toEqual([200, 200]);
      // The run itself stays visible to support, so the check below is about a row that is there.
      expect(JSON.stringify(shown.body), name).toContain(f.runId);
      expect(fieldValues(shown.body), `${name}: support session received ${FIELD}`).toEqual([]);
      if (carrying.has(name)) {
        expect(fieldValues(full.body), `${name}: owner session`).toContainEqual([expect.objectContaining({ commentId: f.answerCommentId })]);
      }
    }
  });
});
