import { randomUUID } from "node:crypto";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, channels, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, projects,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";
import { resolvePaperclipInstanceRoot } from "../home-paths.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "./issues.js";
import { headlessChannelsSchemasRoutes } from "./headless-channels-schemas.js";
import { headlessQueuesEventsRoutes } from "./headless-queues-events.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createReassignmentStop } from "../services/heartbeat/runtime-execution.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";

const REVIEW_STAGE_CODE = "low_trust_assignee_requires_review_stage";

describe("a low-trust boundary that requires an agent review stage", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("low-trust-review-stage-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function fixture(options: {
    requireAgentReviewStage?: boolean | "absent";
    projectRequiresAgentReviewStage?: boolean;
    standardWorker?: boolean;
  } = {}) {
    const companyId = randomUUID();
    const userId = randomUUID();
    const managerId = randomUUID();
    const workerId = randomUUID();
    const reviewerId = randomUUID();
    const insideProjectId = randomUUID();
    const outsideProjectId = randomUUID();
    const parentIssueId = randomUUID();
    const targetIssueId = randomUUID();
    const managerRunId = randomUUID();
    const now = new Date();

    await db.insert(authUsers).values({
      id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now,
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Low trust review stage",
      issuePrefix: `L${companyId.slice(0, 7)}`,
      defaultResponsibleUserId: userId,
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active",
    });
    await db.insert(projects).values([
      {
        id: insideProjectId,
        companyId,
        name: "Allowed",
        status: "in_progress",
        ...(options.projectRequiresAgentReviewStage
          ? {
              executionWorkspacePolicy: {
                authorizationPolicy: {
                  trustBoundary: {
                    mode: "low_trust_review",
                    companyId,
                    projectIds: [insideProjectId],
                    requireAgentReviewStage: true,
                  },
                },
              },
            }
          : {}),
      },
      { id: outsideProjectId, companyId, name: "Elsewhere", status: "in_progress" },
    ]);

    const lowTrustPermissions = (projectIds: string[], requireAgentReviewStage?: boolean | "absent") => ({
      trustPreset: "low_trust_review",
      authorizationPolicy: {
        trustBoundary: {
          mode: "low_trust_review",
          companyId,
          projectIds,
          ...(requireAgentReviewStage === undefined || requireAgentReviewStage === "absent"
            ? {}
            : { requireAgentReviewStage }),
        },
      },
    });
    const workerPermissions = options.standardWorker
      ? {}
      : options.projectRequiresAgentReviewStage
        ? lowTrustPermissions([insideProjectId])
        : lowTrustPermissions(
            [insideProjectId],
            options.requireAgentReviewStage === undefined ? true : options.requireAgentReviewStage,
          );

    await db.insert(agents).values([
      {
        id: managerId, companyId, name: "Manager", role: "ceo", status: "idle",
        adapterType: "paperclip_runner",
        runtimeConfig: { heartbeat: { wakeOnDemand: false } },
      },
      {
        id: workerId, companyId, name: "Worker", role: "engineer", status: "idle",
        adapterType: "paperclip_runner",
        permissions: workerPermissions,
        runtimeConfig: { heartbeat: { wakeOnDemand: false } },
      },
      {
        id: reviewerId, companyId, name: "Reviewer", role: "engineer", status: "idle",
        adapterType: "paperclip_runner",
        runtimeConfig: { heartbeat: { wakeOnDemand: false } },
      },
    ]);
    await db.insert(issues).values([
      {
        id: parentIssueId, companyId, projectId: insideProjectId, title: "Parent",
        status: "in_progress", assigneeAgentId: managerId,
      },
      {
        id: targetIssueId, companyId, projectId: insideProjectId, title: "Existing",
        status: "todo", assigneeAgentId: managerId,
      },
    ]);
    await db.insert(heartbeatRuns).values({
      id: managerRunId, companyId, agentId: managerId, status: "running", runtimeMode: "native",
      nativeIssueId: parentIssueId, invocationSource: "assignment", triggerDetail: "system",
      contextSnapshot: { issueId: parentIssueId },
    });

    const actorFor = (kind: "board" | "agent") => kind === "board"
      ? {
          type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, status: "active", membershipRole: "operator" }],
        }
      : { type: "agent", companyId, agentId: managerId, runId: managerRunId, source: "agent_jwt" };
    const storage = createStorageService(
      createLocalDiskStorageProvider(join(resolvePaperclipInstanceRoot(), "storage", companyId)),
    );
    const clientFor = (kind: "board" | "agent") => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = actorFor(kind) as typeof req.actor;
        next();
      });
      app.use("/api", headlessChannelsSchemasRoutes(db), headlessQueuesEventsRoutes(db), issueRoutes(db, storage));
      app.use(errorHandler);
      return {
        createBatch: (body: Record<string, unknown>) =>
          request(app).post(`/api/companies/${companyId}/issues/batch`).send(body),
        postTask: (body: Record<string, unknown>) =>
          request(app).post(`/api/companies/${companyId}/channels/posts`).send(body),
        createIssue: (body: Record<string, unknown>) =>
          request(app).post(`/api/companies/${companyId}/issues`).send(body),
        createChild: (issueId: string, body: Record<string, unknown>) =>
          request(app).post(`/api/issues/${issueId}/children`).send(body),
        patchIssue: (issueId: string, body: Record<string, unknown>) =>
          request(app).patch(`/api/issues/${issueId}`).send(body),
        assign: (action: "assign" | "handoff") =>
          request(app).post(`/api/issues/${targetIssueId}/${action}`).send({ assignee: workerId }),
        promote: (action: "handoff" | "reopen" | "checkout") =>
          request(app).post(`/api/issues/${targetIssueId}/${action}`).send(action === "checkout"
            ? { agentId: workerId, expectedStatuses: ["backlog", "todo"] } : { status: "todo" }),
      };
    };
    const issuesByTitle = (title: string) => db.select().from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
    const issueById = async (id: string) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
    const agentReviewPolicy = {
      stages: [{
        type: "review",
        participants: [{ type: "agent", agentId: reviewerId }],
      }],
    };
    const userReviewPolicy = {
      stages: [{
        type: "review",
        participants: [{ type: "user", userId }],
      }],
    };
    return {
      companyId, userId, managerId, workerId, reviewerId, insideProjectId, outsideProjectId, managerRunId,
      parentIssueId, targetIssueId, clientFor, issuesByTitle, issueById, agentReviewPolicy,
      userReviewPolicy,
    };
  }

  it.each(["board", "agent"] as const)(
    "refuses %s creation of a task assigned to a flagged worker with no execution policy",
    async actorKind => {
      const f = await fixture();
      const response = await f.clientFor(actorKind).createIssue({
        title: "No review stage", status: "todo", projectId: f.insideProjectId, assigneeAgentId: f.workerId,
      });
      expect(response.status, JSON.stringify(response.body)).toBe(422);
      expect(response.body).toMatchObject({ code: REVIEW_STAGE_CODE });
      expect(response.body.error).toEqual(expect.any(String));
      expect(response.body.error).not.toContain("Allowed");
      expect(await f.issuesByTitle("No review stage")).toHaveLength(0);
    },
  );

  it.each(["board", "agent"] as const)(
    "refuses %s creation with a review stage whose only participant is a user",
    async actorKind => {
      const f = await fixture();
      const response = await f.clientFor(actorKind).createIssue({
        title: "User review stage", status: "todo", projectId: f.insideProjectId,
        assigneeAgentId: f.workerId, executionPolicy: f.userReviewPolicy,
      });
      expect(response.status, JSON.stringify(response.body)).toBe(422);
      expect(response.body).toMatchObject({ code: REVIEW_STAGE_CODE });
      expect(response.body.error).toEqual(expect.any(String));
      expect(await f.issuesByTitle("User review stage")).toHaveLength(0);
    },
  );

  it.each(["board", "agent"] as const)(
    "allows %s creation with a review stage whose participant is the reviewer agent",
    async actorKind => {
      const f = await fixture();
      const response = await f.clientFor(actorKind).createIssue({
        title: "Agent review stage", status: "todo", projectId: f.insideProjectId,
        assigneeAgentId: f.workerId, executionPolicy: f.agentReviewPolicy,
      });
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      expect(response.body).toMatchObject({ assigneeAgentId: f.workerId, projectId: f.insideProjectId });
      expect(await f.issuesByTitle("Agent review stage")).toHaveLength(1);
    },
  );

  it.each(["board", "agent"] as const)(
    "refuses %s reassignment of an existing stage-less task to a flagged worker",
    async actorKind => {
      const f = await fixture();
      const response = await f.clientFor(actorKind).patchIssue(f.targetIssueId, {
        assigneeAgentId: f.workerId,
      });
      expect(response.status, JSON.stringify(response.body)).toBe(422);
      expect(response.body).toMatchObject({ code: REVIEW_STAGE_CODE });
      expect(response.body.error).toEqual(expect.any(String));
      expect((await f.issueById(f.targetIssueId)).assigneeAgentId).toBe(f.managerId);
    },
  );

  it.each(["board", "agent"] as const)(
    "applies the same rule to %s child creation under a parent",
    async actorKind => {
      const f = await fixture();
      const client = f.clientFor(actorKind);
      const refused = await client.createChild(f.parentIssueId, {
        title: "Child without review stage", status: "todo", assigneeAgentId: f.workerId,
      });
      expect(refused.status, JSON.stringify(refused.body)).toBe(422);
      expect(refused.body).toMatchObject({ code: REVIEW_STAGE_CODE });
      expect(refused.body.error).toEqual(expect.any(String));
      expect(await f.issuesByTitle("Child without review stage")).toHaveLength(0);

      const allowed = await client.createChild(f.parentIssueId, {
        title: "Child with agent review stage", status: "todo",
        assigneeAgentId: f.workerId, executionPolicy: f.agentReviewPolicy,
      });
      expect(allowed.status, JSON.stringify(allowed.body)).toBe(201);
      expect(allowed.body).toMatchObject({ assigneeAgentId: f.workerId, parentId: f.parentIssueId });
      expect(await f.issuesByTitle("Child with agent review stage")).toHaveLength(1);
    },
  );

  it.each(["board", "agent"] as const)(
    "keeps today's behavior for %s when the flag is absent",
    async actorKind => {
      const f = await fixture({ requireAgentReviewStage: "absent" });
      const client = f.clientFor(actorKind);
      const inside = await client.createIssue({
        title: "Inside without flag", status: "todo", projectId: f.insideProjectId, assigneeAgentId: f.workerId,
      });
      expect(inside.status, JSON.stringify(inside.body)).toBe(201);

      const outside = await client.createIssue({
        title: "Outside without flag", status: "todo", projectId: f.outsideProjectId, assigneeAgentId: f.workerId,
      });
      if (actorKind === "board") {
        expect(outside.status, JSON.stringify(outside.body)).toBe(201);
      } else {
        expect(outside.status, JSON.stringify(outside.body)).toBe(422);
        expect(outside.body).toMatchObject({ code: "low_trust_assignee_outside_boundary" });
      }
    },
  );

  it.each(["board", "agent"] as const)(
    "never refuses a standard-trust agent for %s",
    async actorKind => {
      const f = await fixture({ standardWorker: true });
      const response = await f.clientFor(actorKind).createIssue({
        title: "Standard trust task", status: "todo", projectId: f.insideProjectId, assigneeAgentId: f.workerId,
      });
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      expect(await f.issuesByTitle("Standard trust task")).toHaveLength(1);
    },
  );

  it("merges requireAgentReviewStage from any boundary source", async () => {
    const f = await fixture({ projectRequiresAgentReviewStage: true });
    const response = await f.clientFor("board").createIssue({
      title: "Project flag task", status: "todo", projectId: f.insideProjectId, assigneeAgentId: f.workerId,
    });
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body).toMatchObject({ code: REVIEW_STAGE_CODE });
    expect(await f.issuesByTitle("Project flag task")).toHaveLength(0);
  });

  it("refuses removing the agent review stage while assigned to a flagged worker, and allows unassigning", async () => {
    const f = await fixture();
    const board = f.clientFor("board");
    const created = await board.createIssue({
      title: "Stage removal task", status: "todo", projectId: f.insideProjectId,
      assigneeAgentId: f.workerId, executionPolicy: f.agentReviewPolicy,
    });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const issueId = created.body.id as string;

    const removed = await board.patchIssue(issueId, { executionPolicy: null });
    expect(removed.status, JSON.stringify(removed.body)).toBe(422);
    expect(removed.body).toMatchObject({ code: REVIEW_STAGE_CODE });
    expect((await f.issueById(issueId)).executionPolicy).toMatchObject({
      stages: [expect.objectContaining({ type: "review" })],
    });

    const unassigned = await board.patchIssue(issueId, { assigneeAgentId: null });
    expect(unassigned.status, JSON.stringify(unassigned.body)).toBe(200);
    expect((await f.issueById(issueId)).assigneeAgentId).toBeNull();
  });

  it("does not let a policy edit remove the reviewer while starting the review", async () => {
    const f = await fixture({ projectRequiresAgentReviewStage: true });
    const board = f.clientFor("board");
    const created = await board.createIssue({ title: "Review handoff", status: "todo", projectId: f.insideProjectId,
      assigneeAgentId: f.workerId, executionPolicy: f.agentReviewPolicy }).expect(201);
    const changed = await board.patchIssue(created.body.id, { status: "in_review", executionPolicy: f.userReviewPolicy });
    expect(changed.status, JSON.stringify(changed.body)).toBe(422);
    expect(changed.body.code).toBe(REVIEW_STAGE_CODE);
    expect((await f.issueById(created.body.id)).assigneeAgentId).toBe(f.workerId);
    // The workflow can still hand off to the named reviewer. The reviewer is not a new worker.
    await board.patchIssue(created.body.id, { status: "in_review" }).expect(200);
    expect((await f.issueById(created.body.id)).assigneeAgentId).toBe(f.reviewerId);
  });

  it("still requires a reviewer when a conflicting issue boundary denies execution", async () => {
    const f = await fixture();
    const response = await f.clientFor("board").createIssue({
      title: "Conflicting scopes", status: "todo", projectId: f.insideProjectId, assigneeAgentId: f.workerId,
      executionPolicy: { authorizationPolicy: { trustBoundary: {
        mode: "low_trust_review", companyId: f.companyId, projectIds: [f.outsideProjectId],
      } } },
    });
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.code).toBe(REVIEW_STAGE_CODE);
    expect(await f.issuesByTitle("Conflicting scopes")).toEqual([]);
  });

  it("checks a change of participants even if the agent keeps the stage id", async () => {
    const f = await fixture();
    const id = randomUUID();
    const policy = { stages: [{ ...f.agentReviewPolicy.stages[0], id }] };
    await db.update(issues).set({ assigneeAgentId: f.workerId, executionPolicy: policy }).where(eq(issues.id, f.targetIssueId));
    const result = await f.clientFor("agent").patchIssue(f.targetIssueId, {
      executionPolicy: { stages: [{ ...f.userReviewPolicy.stages[0], id }] },
    });
    expect(result.status, JSON.stringify(result.body)).toBe(422);
    expect(result.body.code).toBe(REVIEW_STAGE_CODE);
    expect((await f.issueById(f.targetIssueId)).executionPolicy).toEqual(policy);
  });

  it.each(["self", "approval", "foreign", "terminated"] as const)("rejects an invalid reviewer (%s)", async kind => {
    const f = await fixture();
    if (kind === "terminated") await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, f.reviewerId));
    const agentId = kind === "self" ? f.workerId.toUpperCase() : kind === "foreign" ? (await fixture()).reviewerId : f.reviewerId;
    const response = await f.clientFor("board").createIssue({
      title: "No available checker", status: "todo", projectId: f.insideProjectId, assigneeAgentId: f.workerId,
      executionPolicy: { stages: [{ type: kind === "approval" ? "approval" : "review", participants: [{ type: "agent", agentId }] }] },
    });
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.code).toBe(REVIEW_STAGE_CODE);
    expect(await f.issuesByTitle("No available checker")).toEqual([]);
  });

  it.each([true, false])("checks the retained worker when leaving backlog (versioned: %s)", async versioned => {
    const f = await fixture();
    const board = f.clientFor("board");
    const [task] = await db.update(issues).set({ status: "backlog", assigneeAgentId: f.workerId })
      .where(eq(issues.id, f.targetIssueId)).returning();
    const refused = await board.patchIssue(f.targetIssueId, { status: "todo",
      ...(versioned ? { expectedStatusVersion: task!.statusVersion } : {}) });
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe(REVIEW_STAGE_CODE);
    expect((await f.issueById(f.targetIssueId)).status).toBe("backlog");
    await board.patchIssue(f.targetIssueId, { executionPolicy: f.agentReviewPolicy }).expect(200);
    const latest = await f.issueById(f.targetIssueId);
    await board.patchIssue(f.targetIssueId, { status: "todo", ...(versioned ? { expectedStatusVersion: latest.statusVersion } : {}) }).expect(200);
    expect((await f.issueById(f.targetIssueId)).status).toBe("todo");
  });

  it.each(["handoff", "reopen", "checkout"] as const)("checks %s when leaving backlog without a new worker", async action => {
    const f = await fixture();
    const board = f.clientFor("board");
    await db.update(issues).set({ status: "backlog", assigneeAgentId: f.workerId }).where(eq(issues.id, f.targetIssueId));
    const result = await board.promote(action);
    expect(result.status, JSON.stringify(result.body)).toBe(422);
    expect(result.body.code).toBe(REVIEW_STAGE_CODE);
    expect((await f.issueById(f.targetIssueId)).status).toBe("backlog");
    await board.patchIssue(f.targetIssueId, { executionPolicy: f.agentReviewPolicy }).expect(200);
    await board.promote(action).expect(200);
    expect((await f.issueById(f.targetIssueId)).status).toBe(action === "checkout" ? "in_progress" : "todo");
  });

  it("refuses checkout of unassigned work and does not set an owner", async () => {
    const f = await fixture();
    await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, f.targetIssueId));
    const result = await f.clientFor("board").promote("checkout");
    expect(result.status, JSON.stringify(result.body)).toBe(422);
    expect(result.body.code).toBe(REVIEW_STAGE_CODE);
    expect((await f.issueById(f.targetIssueId)).assigneeAgentId).toBeNull();
  });

  it("leaves ordinary checkout of already assigned work alone", async () => {
    const f = await fixture();
    await db.update(issues).set({ assigneeAgentId: f.workerId }).where(eq(issues.id, f.targetIssueId));
    await f.clientFor("board").promote("checkout").expect(200);
    expect((await f.issueById(f.targetIssueId)).status).toBe("in_progress");
  });

  it("lets the board cancel an existing task when the workflow clears its monitor", async () => {
    const f = await fixture();
    const nextCheckAt = new Date(Date.now() + 60_000);
    await db.update(issues).set({ status: "in_progress", assigneeAgentId: f.workerId, monitorNextCheckAt: nextCheckAt,
      executionPolicy: { stages: [], monitor: { nextCheckAt: nextCheckAt.toISOString() } } }).where(eq(issues.id, f.targetIssueId));
    const cancelled = await f.clientFor("board").patchIssue(f.targetIssueId, { status: "cancelled" });
    expect(cancelled.status, JSON.stringify(cancelled.body)).toBe(200);
    expect(await f.issueById(f.targetIssueId)).toMatchObject({ status: "cancelled", monitorNextCheckAt: null });
  });

  it("refuses a new assignee before stopping the current run", async () => {
    const f = await fixture();
    await db.update(issues).set({ executionRunId: f.managerRunId }).where(eq(issues.id, f.parentIssueId));
    const result = await f.clientFor("board").patchIssue(f.parentIssueId, { assigneeAgentId: f.workerId });
    expect(result.status, JSON.stringify(result.body)).toBe(422);
    expect(result.body.code).toBe(REVIEW_STAGE_CODE);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.managerRunId));
    expect(run?.status).toBe("running");
    expect((await f.issueById(f.parentIssueId)).executionRunId).toBe(f.managerRunId);
  });

  it("does not drop an issue's own review requirement by clearing its entire policy", async () => {
    const f = await fixture({ requireAgentReviewStage: false });
    const board = f.clientFor("board");
    const executionPolicy = { ...f.agentReviewPolicy, authorizationPolicy: { trustBoundary: {
      mode: "low_trust_review", companyId: f.companyId, projectIds: [f.insideProjectId], requireAgentReviewStage: true,
    } } };
    await board.patchIssue(f.targetIssueId, { assigneeAgentId: f.workerId, executionPolicy }).expect(200);
    const result = await board.patchIssue(f.targetIssueId, { executionPolicy: null });
    expect(result.status, JSON.stringify(result.body)).toBe(422);
    expect(result.body.code).toBe(REVIEW_STAGE_CODE);
    await board.patchIssue(f.targetIssueId, { executionPolicy: null, assigneeAgentId: null }).expect(200);
    await board.patchIssue(f.targetIssueId, { assigneeAgentId: f.workerId }).expect(200);
  });

  it("refuses the entire headless batch before inserting a task for a flagged worker", async () => {
    const f = await fixture();
    const board = f.clientFor("board");
    const first = { title: "First task", assigneeAgentId: f.reviewerId };
    const second = { title: "Second task", assigneeAgentId: f.workerId };
    const plan = { projectId: f.insideProjectId, idempotencyKey: randomUUID() };
    const refused = await board.createBatch({ ...plan, tasks: [first, second] });
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe(REVIEW_STAGE_CODE);
    expect(await f.issuesByTitle(first.title)).toEqual([]);
    expect(await f.issuesByTitle(second.title)).toEqual([]);
    await board.createBatch({ ...plan, tasks: [first] }).expect(201);
    expect(await f.issuesByTitle(first.title)).toHaveLength(1);
  });

  it("refuses a channel task for a flagged worker and checks the channel's default project", async () => {
    const f = await fixture();
    const post = { channel: "work", title: "Channel task", status: "todo", for: "@Worker" };
    const refused = await f.clientFor("board").postTask(post);
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe(REVIEW_STAGE_CODE);
    expect(await f.issuesByTitle(post.title)).toEqual([]);

    const g = await fixture({ projectRequiresAgentReviewStage: true });
    await db.insert(channels).values({ companyId: g.companyId, path: post.channel, defaultProjectId: g.insideProjectId });
    const board = g.clientFor("board");
    const inherited = await board.postTask({ ...post, idempotencyKey: randomUUID() });
    expect(inherited.status, JSON.stringify(inherited.body)).toBe(422);
    expect(inherited.body.code).toBe(REVIEW_STAGE_CODE);
    expect(await g.issuesByTitle(post.title)).toEqual([]);
    await board.postTask({ ...post, projectId: null }).expect(201);
    expect(await g.issuesByTitle(post.title)).toMatchObject([{ projectId: null, assigneeAgentId: g.workerId }]);
  });

  for (const action of ["assign", "handoff"] as const) {
    it.each(["board", "agent"] as const)(`checks headless ${action} by %s before ownership changes`, async kind => {
      const f = await fixture();
      const client = f.clientFor(kind);
      const response = await client.assign(action);
      expect(response.status, JSON.stringify(response.body)).toBe(422);
      expect(response.body.code).toBe(REVIEW_STAGE_CODE);
      expect((await f.issueById(f.targetIssueId)).assigneeAgentId).toBe(f.managerId);
      await f.clientFor("board").patchIssue(f.targetIssueId, { executionPolicy: f.agentReviewPolicy }).expect(200);
      await client.assign(action).expect(200);
      expect((await f.issueById(f.targetIssueId)).assigneeAgentId).toBe(f.workerId);
    });
  }

  it("checks both native assignment tools before a write, and allows a staged reassignment", async () => {
    const f = await fixture();
    await db.update(issues).set({ executionRunId: f.managerRunId }).where(eq(issues.id, f.parentIssueId));
    const heartbeat = heartbeatService(db);
    const authority = new PaperclipRunnerToolAuthority(db, { companyId: f.companyId, agentId: f.managerId, issueId: f.parentIssueId,
      runId: f.managerRunId, enqueueWakeup: heartbeat.wakeup,
      stopTaskForReassignment: createReassignmentStop(db, { getRun: heartbeat.getRun, cancelRunInternal: heartbeat.cancelRun }) });
    const refused = { status: 422, details: { code: REVIEW_STAGE_CODE, assigneeAgentId: f.workerId } };
    await expect(authority.execute({ tool: "create_task", callId: randomUUID(), arguments: {
      title: "Native child", projectId: f.insideProjectId, assigneeActorId: f.workerId, idempotencyKey: "new" },
    })).rejects.toMatchObject(refused);
    expect(await f.issuesByTitle("Native child")).toEqual([]);
    const reassign = async () => authority.execute({ tool: "reassign_task", callId: randomUUID(), arguments: {
      taskId: f.targetIssueId, assigneeActorId: f.workerId, expectedAssigneeActorId: f.managerId,
      expectedStatusVersion: (await f.issueById(f.targetIssueId)).statusVersion, reason: "Delegate", idempotencyKey: "move" },
    });
    await expect(reassign()).rejects.toMatchObject(refused);
    expect((await f.issueById(f.targetIssueId)).assigneeAgentId).toBe(f.managerId);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.targetIssueId))).toEqual([]);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, f.workerId))).toEqual([]);
    await f.clientFor("board").patchIssue(f.targetIssueId, { executionPolicy: f.agentReviewPolicy }).expect(200);
    await expect(reassign()).resolves.toMatchObject({ disposition: "applied" });
  });

  it("keeps an unflagged outside assignment editable without checking it as a new agent assignment", async () => {
    const f = await fixture({ requireAgentReviewStage: "absent" });
    await db.update(issues).set({ assigneeAgentId: f.workerId, projectId: f.outsideProjectId }).where(eq(issues.id, f.targetIssueId));
    const result = await f.clientFor("agent").patchIssue(f.targetIssueId, { executionPolicy: f.agentReviewPolicy });
    expect(result.status, JSON.stringify(result.body)).toBe(200);
    expect((await f.issueById(f.targetIssueId)).assigneeAgentId).toBe(f.workerId);
  });

  it("keeps the existing low-trust assignee outside boundary behavior unchanged", async () => {
    const f = await fixture();
    await db.update(agents).set({
      permissions: {
        trustPreset: "low_trust_review",
        authorizationPolicy: {
          trustBoundary: {
            mode: "low_trust_review",
            companyId: f.companyId,
            projectIds: [f.insideProjectId],
          },
        },
      },
    }).where(eq(agents.id, f.workerId));
    await db.update(issues).set({ executionPolicy: null }).where(eq(issues.id, f.targetIssueId));
    const response = await f.clientFor("agent").createIssue({
      title: "Agent outside boundary", status: "todo", projectId: f.outsideProjectId, assigneeAgentId: f.workerId,
    });
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body).toMatchObject({ code: "low_trust_assignee_outside_boundary" });
  });
});
