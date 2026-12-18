import { randomUUID } from "node:crypto";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, cases, caseHandoffs, companies, companyMemberships, createDb,
  heartbeatRuns, issueComments, issues, projects,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { resolvePaperclipInstanceRoot } from "../../home-paths.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { heartbeatService } from "../heartbeat.js";
import { createReassignmentStop } from "../heartbeat/runtime-execution.js";
import { instanceSettingsService } from "../instance-settings.js";
import { authorizationService } from "../authorization.js";
import { canActorReadCase } from "../case-access.js";
import { withHumanDirectedWork } from "../human-directed-work.js";
import { assertLowTrustWorkspaceIsolation } from "../low-trust-runtime-containment.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";

describe("the assignee's low-trust boundary at assignment", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("runner-assignment-boundary-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), reviewer = randomUUID(), userId = randomUUID();
    const issueId = randomUUID(), runId = randomUUID(), targetId = randomUUID(), capacity = randomUUID();
    const inside = randomUUID(), outside = randomUUID(), now = new Date();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    await db.insert(companies).values({ id: companyId, name: "Assignment", issuePrefix: `T${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" });
    await db.insert(projects).values([{ id: inside, companyId, name: "Allowed", status: "in_progress" },
      { id: outside, companyId, name: "Elsewhere", status: "in_progress" }]);
    const permissions = (id: string) => ({ trustPreset: "low_trust_review", authorizationPolicy: {
      trustBoundary: { mode: "low_trust_review", companyId, projectIds: [id] },
    } });
    await db.insert(agents).values([
      { id: agentId, companyId, name: "Manager", role: "ceo", status: "running", adapterType: "paperclip_runner" },
      { id: reviewer, companyId, name: "Reviewer", role: "engineer", status: "running", adapterType: "paperclip_runner",
        permissions: permissions(inside), runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } },
    ]);
    await db.insert(issues).values([
      { id: issueId, companyId, projectId: outside, title: "Coordinate", status: "in_progress", assigneeAgentId: agentId },
      { id: targetId, companyId, projectId: outside, title: "Existing", status: "todo", assigneeAgentId: agentId },
    ]);
    await db.insert(heartbeatRuns).values([
      { id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId } },
      { id: capacity, companyId, agentId: reviewer, status: "running", startedAt: now },
    ]);
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db);
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId, casesEnabled: true, enqueueWakeup: heartbeat.wakeup,
      stopTaskForReassignment: createReassignmentStop(db, { getRun: heartbeat.getRun, cancelRunInternal: heartbeat.cancelRun }) });
    const create = (projectId?: string) => authority.execute({ tool: "create_task", callId: randomUUID(),
      arguments: { title: "Review this", assigneeActorId: reviewer, ...(projectId ? { projectId } : {}), idempotencyKey: "create" } });
    const reassign = (expectedStatusVersion = 0) => authority.execute({ tool: "reassign_task", callId: randomUUID(), arguments: { taskId: targetId,
      assigneeActorId: reviewer, expectedAssigneeActorId: agentId, expectedStatusVersion, reason: "Review this", idempotencyKey: "move" } });
    const rest = (board = false) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = board ? { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, status: "active", membershipRole: "operator" }] } :
          { type: "agent", companyId, agentId, runId, source: "agent_jwt" };
        next();
      });
      app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(resolvePaperclipInstanceRoot(), "storage", companyId)))));
      app.use(errorHandler);
      return request(app).post(`/api/companies/${companyId}/issues`).send({ title: "Review this", status: "todo", projectId: outside, assigneeAgentId: reviewer });
    };
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, reviewer));
    const refusal = { status: 422, details: { code: "low_trust_assignee_outside_boundary", assigneeAgentId: reviewer,
      allowedProjectIds: [inside] }, message: expect.stringContaining('Reviewer may work only in project "Allowed"') };
    return { companyId, agentId, issueId, runId, authority, reviewer, inside, outside, targetId, capacity, create, reassign, rest, wakes, refusal, permissions };
  }

  it("refuses create_task in the inherited outside project before any task or wake", async () => {
    const f = await fixture();
    await expect.soft(f.create()).rejects.toMatchObject(f.refusal);
    expect.soft(await db.select().from(issues).where(eq(issues.companyId, f.companyId))).toHaveLength(2);
    expect.soft(await f.wakes()).toHaveLength(0);
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(2);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]?.status).toBe("running");
    await expect(f.create(f.inside)).resolves.toMatchObject({ disposition: "applied" });
  });

  it("refuses reassign_task without changing the target, posting a comment or waking the reviewer", async () => {
    const f = await fixture();
    await expect.soft(f.reassign()).rejects.toMatchObject({ ...f.refusal, message: expect.stringContaining("The task was not assigned") });
    const [task] = await db.select().from(issues).where(eq(issues.id, f.targetId));
    expect.soft(task).toMatchObject({ assigneeAgentId: f.agentId, statusVersion: 0 });
    expect.soft(await db.select().from(issueComments).where(eq(issueComments.issueId, f.targetId))).toHaveLength(0);
    expect.soft(await f.wakes()).toHaveLength(0);
    expect(await db.select().from(activityLog).where(and(eq(activityLog.entityId, f.targetId), eq(activityLog.action, "issue.reassigned")))).toHaveLength(0);
  });

  it("reassigns an allowed task with no active target run", async () => {
    const f = await fixture();
    await db.update(agents).set({ permissions: f.permissions(f.outside) }).where(eq(agents.id, f.reviewer));
    await expect(f.reassign()).resolves.toMatchObject({ disposition: "applied" });
    const [target] = await db.select().from(issues).where(eq(issues.id, f.targetId));
    expect(target?.assigneeAgentId).toBe(f.reviewer);
    expect(await f.wakes()).toMatchObject([{ status: "queued", payload: { issueId: f.targetId } }]);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]?.status).toBe("running");
  });

  it("leaves the old run alone on refusal, then stops it for an allowed reassignment", async () => {
    const f = await fixture();
    const [old] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.targetId,
      invocationSource: "assignment", triggerDetail: "system", status: "running", startedAt: new Date(),
      // The current run is still preparing. No provider action needs reconciliation after Stop.
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } }, contextSnapshot: { issueId: f.targetId } }).returning();
    const [active] = await db.update(issues).set({ status: "in_progress", executionRunId: old!.id, checkoutRunId: old!.id })
      .where(eq(issues.id, f.targetId)).returning();
    const run = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)).then(rows => rows[0]);
    await expect(f.reassign(active!.statusVersion)).rejects.toMatchObject({ status: 422, details: f.refusal.details });
    expect((await run(old!.id))?.status).toBe("running");
    expect((await run(f.runId))?.status).toBe("running");
    await db.update(agents).set({ permissions: f.permissions(f.outside) }).where(eq(agents.id, f.reviewer));
    await expect(f.reassign(active!.statusVersion)).resolves.toMatchObject({ disposition: "applied" });
    expect(await run(old!.id)).toMatchObject({ status: "cancelled", errorCode: "issue_reassigned" });
    expect((await run(f.runId))?.status).toBe("running");
    const [moved] = await db.select().from(issues).where(eq(issues.id, f.targetId));
    expect(moved?.assigneeAgentId).toBe(f.reviewer);
    expect(await f.wakes()).toMatchObject([{ status: "queued" }]);
  });

  it("does not disclose a private boundary project", async () => {
    const f = await fixture();
    await db.update(projects).set({ visibility: "private" }).where(eq(projects.id, f.inside));
    const denied = await f.rest().expect(422);
    expect(denied.body.details.allowedProjectIds).toEqual([]);
    expect(denied.body.error).not.toContain("Allowed");
    await expect(f.create()).rejects.toMatchObject({ status: 422, message: denied.body.error, details: denied.body.details });
  });

  it.each(["new", "existing"])("rejects an outside handoff_case before routing the primary task: %s", async kind => {
    await instanceSettingsService(db).updateExperimental({ enableCases: true });
    const f = await fixture();
    const call = { tool: "handoff_case", callId: randomUUID(), arguments: {
      case: { create: { caseType: "work", title: "Review this", projectId: f.outside } },
      workflow_document_text: "# Workflow\nReview the change.",
      ...(kind === "existing" ? { bindIssueId: f.issueId, expectedIssueStatusVersion: 0 } : {}),
      toAgentId: f.reviewer, phase: "implementation", instructions: "Review the change", idempotencyKey: randomUUID(),
    } };
    await expect(f.authority.execute(call)).rejects.toMatchObject({ status: 403, message: "Recipient cannot access the case" });
    expect.soft(await db.select().from(cases).where(eq(cases.companyId, f.companyId))).toHaveLength(0);
    expect.soft(await db.select().from(caseHandoffs).where(eq(caseHandoffs.companyId, f.companyId))).toHaveLength(0);
    expect.soft(await db.select().from(issues).where(eq(issues.companyId, f.companyId))).toHaveLength(2);
    expect(await f.wakes()).toHaveLength(0);
    // Only the recipient's trust policy changes. The same handoff now succeeds.
    await db.update(agents).set({ permissions: {} }).where(eq(agents.id, f.reviewer));
    const receipt = await f.authority.execute(call) as { caseId: string; taskId: string };
    const recipient = { type: "agent" as const, companyId: f.companyId, agentId: f.reviewer };
    expect(await canActorReadCase(db, recipient, receipt.caseId)).toBe(true);
    await db.update(agents).set({ permissions: f.permissions(f.inside) }).where(eq(agents.id, f.reviewer));
    const [own] = await db.insert(issues).values({ companyId: f.companyId, projectId: f.inside,
      title: "Permitted", status: "in_progress", assigneeAgentId: f.reviewer }).returning();
    const [active] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.reviewer, issueId: own!.id,
      contextSnapshot: { issueId: own!.id }, status: "running" }).returning();
    for (const actor of [recipient, { ...recipient, runId: active!.id }]) {
      expect(await authorizationService(db).decide({ actor, action: "issue:read", resource: {
        type: "issue", companyId: f.companyId, issueId: receipt.taskId } })).toMatchObject({ allowed: false, reason: "deny_low_trust_boundary" });
      expect(await canActorReadCase(db, actor, receipt.caseId)).toBe(false);
    }
  });

  it.each(["assign", "handoff"])("rejects an outside headless %s before ownership changes", async action => {
    const f = await fixture();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", companyId: f.companyId, agentId: f.agentId, source: "agent_key" };
      next();
    });
    app.use("/api", headlessQueuesEventsRoutes(db));
    app.use(errorHandler);
    const assign = () => request(app).post(`/api/issues/${f.targetId}/${action}`).send({ assignee: f.reviewer });
    const response = await assign();
    expect.soft(response.status, response.body.error).toBe(422);
    expect.soft(response.body.details).toEqual(f.refusal.details);
    expect((await db.select().from(issues).where(eq(issues.id, f.targetId)))[0]?.assigneeAgentId).toBe(f.agentId);
    expect(await f.wakes()).toHaveLength(0);
    await db.update(agents).set({ permissions: f.permissions(f.outside) }).where(eq(agents.id, f.reviewer));
    await assign().expect(200);
    expect((await db.select().from(issues).where(eq(issues.id, f.targetId)))[0]?.assigneeAgentId).toBe(f.reviewer);
  });

  it("keeps the REST agent refusal", async () => {
    const f = await fixture();
    const response = await f.rest().expect(422);
    expect(response.body).toMatchObject({ error: f.refusal.message, details: f.refusal.details });
    expect(await f.wakes()).toHaveLength(0);
  });

  it.each(["board outside", "agent inside"])("starts the assigned run: %s", async kind => {
    const f = await fixture();
    if (kind === "board outside") await f.rest(true).expect(201);
    else await f.create(f.inside);
    await expect.poll(async () => (await f.wakes()).some(row => row.status === "queued")).toBe(true);
    const [created] = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.title, "Review this")));
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.reviewer));
    let started = false;
    const heartbeat = heartbeatService(db, { beforeRunAttempt: async runId => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const resolution = await withHumanDirectedWork(db, resolveCoreTrustPreset({ companyId: f.companyId, agent }),
        { companyId: f.companyId, agentId: f.reviewer, runId });
      try {
        await assertLowTrustWorkspaceIsolation({ db, resolution, issue: created!, isolatedWorkspacesEnabled: true,
          effectiveExecutionWorkspaceMode: "isolated_workspace", selectedEnvironmentDriver: "plugin", adapterType: "paperclip_runner" });
        started = resolution.kind === "low_trust_review" && run?.status === "running" && run.contextSnapshot?.issueId === created!.id;
      } finally {
        // End the probe after the real claim and boundary check, before provider startup.
        await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      }
    } });
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.capacity));
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.reviewer);
    await heartbeat.drainActiveRunExecutions();
    expect(started).toBe(true);
  });

  it("replays committed create and reassign receipts after a boundary change", async () => {
    const f = await fixture();
    await db.update(agents).set({ permissions: f.permissions(f.outside) }).where(eq(agents.id, f.reviewer));
    const created = await f.create(), reassigned = await f.reassign();
    await db.update(agents).set({ permissions: f.permissions(f.inside) }).where(eq(agents.id, f.reviewer));
    expect(await f.create()).toEqual(created);
    expect(await f.reassign()).toEqual(reassigned);
    expect(await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.title, "Review this")))).toHaveLength(1);
    expect(await db.select().from(activityLog).where(and(eq(activityLog.entityId, f.targetId), eq(activityLog.action, "issue.reassigned")))).toHaveLength(1);
  });
});
