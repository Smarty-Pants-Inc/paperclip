import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issueAccessGrants, issueComments, issueRecoveryActions, issueRelations, issues, projects, projectWorkspaces,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { authorizationService } from "../authorization.js";
import { addAgentProjectAccess } from "../agent-project-access.js";
import { attentionService } from "../attention.js";
import { logActivity } from "../activity-log.js";
import { approvalService } from "../approvals.js";
import { issueApprovalService } from "../issue-approvals.js";
import { assignTask, handoffTask } from "../headless-task-workflows.js";
import { heartbeatService } from "../heartbeat.js";
import { buildPaperclipWakePayload } from "../heartbeat/run-preparation.js";
import { issueService } from "../issues.js";
import { assertLowTrustWorkspaceIsolation } from "../low-trust-runtime-containment.js";
import { PaperclipRunnerToolAuthority } from "../native-runtime/paperclip-runner-tool-authority.js";
import { ProjectAccessDeniedError } from "../project-access-denial.js";
import { assertTaskWorkspaceSourceProjectAccess } from "../task-workspace-access.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { resolveAndRetainRunTrustPreset } from "../run-trust-preset.js";
import { preparedContextSnapshot } from "../withheld-answers.js";
import { resolveCoreTrustPreset } from "../trust-preset-resolver.js";
import { verifyBlockerStallWake } from "./blocker-stall-wakeups.js";

type Maker = "creator" | "assigner" | "terminated" | "closed" | "none" | "person assigned";
const mismatch = "low_trust_boundary_mismatch";
const denied = "project_access_denied";

describe("assignment refused at the low-trust boundary", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("assignment-boundary-recovery-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
  }, 60_000);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function recover(maker: Maker, errorCode: string, blockedOrigin = false, oldRun = false, privateBoundary = false,
    change?: "assign" | "handoff" | "repaired" | "no access" | "retained source" | "private task" |
      "release checkout" | "same owner checkout" | "issue scope" | "source scope" | "origin scope" |
      "edit" | "patch assignment" | "legacy edit" | "legacy assignment" | "pending approval") {
    const companyId = randomUUID(), creator = randomUUID(), reviewer = randomUUID(), userId = randomUUID();
    const makerId = maker === "assigner" ? randomUUID() : creator;
    const editorId = randomUUID(), editorOriginId = randomUUID(), editorRunId = randomUUID();
    let issueId: string = randomUUID();
    const parentId = randomUUID(), originId = randomUUID(), originRunId = randomUUID(), runId = randomUUID();
    const inside = randomUUID(), outside = randomUUID(), now = new Date(), earlier = new Date(Date.now() - 20 * 60_000);
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    await db.insert(companies).values({ id: companyId, name: "Assignment", issuePrefix: `T${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    const memberships = await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" }).returning();
    await db.insert(projects).values([{ id: inside, companyId, name: "Allowed", status: "in_progress", visibility: privateBoundary ? "private" : "open" },
      { id: outside, companyId, name: "Elsewhere", status: "in_progress" }]);
    const [agent] = await db.insert(agents).values({ id: reviewer, companyId, name: "Reviewer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", permissions: { trustPreset: "low_trust_review", authorizationPolicy: {
        trustBoundary: { mode: "low_trust_review", companyId, projectIds: [inside] },
      } } }).returning();
    await db.insert(agents).values({ id: makerId, companyId, name: "Manager", role: "ceo", status: maker === "terminated" ? "terminated" : "running",
      adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    if (maker === "assigner") await db.insert(agents).values({ id: creator, companyId, name: "Original author", role: "engineer", status: "idle", adapterType: "process" });
    // The task the maker was working on is not the refused task's parent.
    await db.insert(issues).values([{ id: originId, companyId, projectId: outside, title: "Coordinate", responsibleUserId: userId,
      status: maker === "closed" ? "done" : blockedOrigin ? "blocked" : "in_progress", assigneeAgentId: makerId },
      { id: parentId, companyId, projectId: outside, title: "Completed project", status: "done" }]);
    await db.insert(heartbeatRuns).values({ id: originRunId, companyId, agentId: makerId, issueId: originId, status: "succeeded",
      responsibleUserId: userId, contextSnapshot: { issueId: originId }, createdAt: earlier, finishedAt: earlier });
    // Keep the recovery wake queued for inspection without executing a provider.
    if (maker !== "terminated") await db.insert(heartbeatRuns).values({ companyId, agentId: makerId, status: "running", startedAt: now });
    if (errorCode === denied && maker === "creator") {
      // The assignment was valid before the project grant changed. Use the runner's real creation receipt.
      await db.update(agents).set({ permissions: {} }).where(eq(agents.id, reviewer));
      await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: originId, finishedAt: null })
        .where(eq(heartbeatRuns.id, originRunId));
      await db.update(issues).set({ executionRunId: originRunId }).where(eq(issues.id, originId));
      const tools = new PaperclipRunnerToolAuthority(db, { companyId, agentId: makerId, issueId: originId, runId: originRunId,
        enqueueWakeup: heartbeat.wakeup });
      const editorAssigned = change === "patch assignment" || change === "legacy assignment";
      if (editorAssigned || change === "edit" || change === "legacy edit") {
        await db.insert(agents).values({ id: editorId, companyId, name: "Editor", role: "ceo", status: "running",
          adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
        await db.insert(issues).values({ id: editorOriginId, companyId, projectId: outside, title: "Triage", status: "in_progress",
          assigneeAgentId: editorId, responsibleUserId: userId });
        await db.insert(heartbeatRuns).values({ id: editorRunId, companyId, agentId: editorId, issueId: editorOriginId,
          status: "running", responsibleUserId: userId, contextSnapshot: { issueId: editorOriginId }, startedAt: now });
      }
      const receipt = await tools.execute({ tool: "create_task", callId: randomUUID(), arguments: {
        title: "Outside review", assigneeActorId: editorAssigned ? editorId : reviewer,
        projectId: outside, status: "backlog", idempotencyKey: "review" } });
      expect(receipt).toMatchObject({ disposition: "applied" });
      issueId = (receipt as { task: { id: string } }).task.id;
      if (change === "edit" || change === "patch assignment") {
        const app = express();
        app.use(express.json());
        app.use((req, _res, next) => {
          req.actor = { type: "agent", source: "agent_jwt", companyId, agentId: editorId, runId: editorRunId,
            onBehalfOfUserId: userId, onBehalfOfMemberships: memberships };
          next();
        });
        app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), randomUUID())))));
        const patch = await request(app).patch(`/api/issues/${issueId}`).send({ priority: "high", assigneeAgentId: reviewer });
        expect(patch.status, patch.body.error).toBe(200);
        const history = await db.select().from(activityLog).where(eq(activityLog.entityId, issueId));
        const event = history.find(row => row.action === "issue.updated" && row.runId === editorRunId);
        expect(event?.details).toMatchObject({ assigneeAgentId: reviewer, changes: { priority: { to: "high" } } });
        if (change === "edit") expect(event?.details?.changes).not.toHaveProperty("assigneeAgentId");
        else expect(event?.details?.changes).toMatchObject({ assigneeAgentId: { from: editorId, to: reviewer } });
      }
      if (change === "legacy edit" || change === "legacy assignment") {
        const service = issueService(db);
        const previous = await service.getById(issueId);
        const updated = await service.update(issueId, { assigneeAgentId: reviewer, priority: "high" });
        // The older activity shape has before/after fields, not a changes object.
        await logActivity(db, { companyId, actorType: "agent", actorId: editorId, agentId: editorId, runId: editorRunId,
          action: "issue.updated", entityType: "issue", entityId: issueId,
          details: { assigneeAgentId: updated!.assigneeAgentId, _previous: { assigneeAgentId: previous!.assigneeAgentId } } });
      }
      if (change === "assign" || change === "handoff") {
        const actor = { companyId, companyName: "Assignment", companyPrefix: `T${companyId.slice(0, 7)}`,
          agentIdentityPolicy: "open_local_profiles" as const, principalType: "local_trusted" as const, userId,
          agentId: null, agentName: null, agentRole: null, actorProfile: null, scopes: null, isInstanceAdmin: true, responsibleUserId: userId };
        await assignTask(db, issueId, actor, { unassign: true });
        if (change === "assign") await assignTask(db, issueId, actor, { assigneeAgentId: reviewer, keepStatus: true });
        else await handoffTask(db, issueId, actor, { assignee: reviewer });
      }
      if (change === "release checkout" || change === "same owner checkout") {
        // Exercise the actual board activity writers without starting a provider.
        await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: false } } }).where(eq(agents.id, reviewer));
        const app = express();
        app.use(express.json());
        app.use((req, _res, next) => {
          req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true };
          next();
        });
        app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), randomUUID())))));
        if (change === "release checkout") {
          const released = await request(app).post(`/api/issues/${issueId}/release`).expect(200);
          expect(released.body.assigneeAgentId).toBeNull();
        }
        const checkout = await request(app).post(`/api/issues/${issueId}/checkout`)
          .send({ agentId: reviewer, expectedStatuses: ["backlog"] }).expect(200);
        expect(checkout.body.assigneeAgentId).toBe(reviewer);
      }
      await db.update(agents).set({ permissions: agent!.permissions }).where(eq(agents.id, reviewer));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: earlier }).where(eq(heartbeatRuns.id, originRunId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, originId));
      await db.update(issues).set({ status: "in_progress", createdAt: earlier, updatedAt: earlier }).where(eq(issues.id, issueId));
    } else {
      await db.insert(issues).values({ id: issueId, companyId, projectId: outside, title: "Outside review", status: "in_progress",
        identifier: `T${companyId.slice(0, 7)}-2`, issueNumber: 2, assigneeAgentId: reviewer, responsibleUserId: userId,
        createdByAgentId: maker === "none" ? null : creator, parentId,
        originRunId: maker === "none" || maker === "assigner" ? null : originRunId, createdAt: earlier, updatedAt: earlier });
    }
    if (change === "private task") {
      await db.update(issues).set({ visibility: "private", privacyRootIssueId: issueId }).where(eq(issues.id, issueId));
      await db.insert(issueAccessGrants).values({ issueId, subjectType: "agent", subjectId: makerId, source: "explicit", grantedByUserId: userId });
    }
    if (change === "origin scope") await db.update(issues).set({ executionPolicy: { authorizationPolicy: {
      trustBoundary: { mode: "low_trust_review", companyId, issueIds: [originId] },
    } } }).where(eq(issues.id, originId));
    const scoped = change === "issue scope" || change === "source scope";
    const sourceProjectId = change === "source scope" ? inside : outside;
    if (scoped) {
      const policy = { authorizationPolicy: { trustBoundary: { mode: "low_trust_review", companyId, issueIds: [issueId] } } };
      await db.update(agents).set({ permissions: {} }).where(eq(agents.id, reviewer));
      const [source] = await db.insert(projectWorkspaces).values({ companyId, projectId: sourceProjectId,
        name: "Configured source", cwd: "/workspace/review" }).returning();
      if (change === "source scope") await db.update(projects).set({ executionWorkspacePolicy: policy }).where(eq(projects.id, inside));
      await db.update(issues).set({ executionPolicy: change === "issue scope" ? policy : null,
        projectWorkspaceId: source!.id, workspaceSelection: { version: 1, source: "explicit", selection: {
          kind: "configured_source", projectWorkspaceId: source!.id, mode: "managed_isolated" } } }).where(eq(issues.id, issueId));
    }
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    if (blockedOrigin) await db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: originId, type: "blocks" });
    if (maker === "assigner" || maker === "person assigned") await db.insert(activityLog).values({ companyId,
      ...(maker === "assigner" ? { actorType: "agent", actorId: makerId, agentId: makerId, runId: originRunId }
        : { actorType: "user", actorId: userId }), entityType: "issue", entityId: issueId, action: "issue.reassigned", createdAt: earlier,
      details: { previousAssigneeAgentId: creator, assigneeAgentId: reviewer, changed: true } });
    if (errorCode === mismatch) {
      await expect(assertLowTrustWorkspaceIsolation({ db, resolution: resolveCoreTrustPreset({ companyId, agent }), issue: task!,
        isolatedWorkspacesEnabled: true, effectiveExecutionWorkspaceMode: "isolated_workspace", selectedEnvironmentDriver: "plugin",
        adapterType: "paperclip_runner" })).rejects.toMatchObject({ status: 422, details: { code: errorCode } });
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: reviewer, issueId, status: "running", responsibleUserId: userId,
      runtimeMode: "legacy", invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      startedAt: earlier, createdAt: earlier, updatedAt: earlier });
    if (errorCode === denied) {
      if (scoped) {
        const [source] = await db.select().from(projects).where(eq(projects.id, sourceProjectId));
        await resolveAndRetainRunTrustPreset(db, { companyId, runId, agentId: reviewer, issue: task, workspaceSourceProject: source });
        await assertTaskWorkspaceSourceProjectAccess(db, { type: "agent", agentId: reviewer, companyId }, companyId, outside);
      }
      await expect(assertTaskWorkspaceSourceProjectAccess(db, { type: "agent", agentId: reviewer, companyId, runId, onBehalfOfUserId: userId },
        companyId, sourceProjectId)).rejects.toBeInstanceOf(ProjectAccessDeniedError);
    }
    await db.update(heartbeatRuns).set({ status: "failed", errorCode, finishedAt: earlier, updatedAt: earlier,
      resultJson: { ...(oldRun ? {} : { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } }),
        ...(errorCode === denied ? { projectAccessDenied: { projectId: sourceProjectId } } : {}) } }).where(eq(heartbeatRuns.id, runId));
    const restore = () => addAgentProjectAccess(db, { type: "board", source: "local_implicit" }, companyId, reviewer, [outside]);
    const revoke = () => db.update(agents).set({ permissions: { trustPreset: "low_trust_review", authorizationPolicy: {
      trustBoundary: { mode: "low_trust_review", companyId, issueIds: [originId] },
    } } }).where(eq(agents.id, makerId));
    if (change === "retained source") {
      const [source] = await db.insert(projectWorkspaces).values({ companyId, projectId: outside,
        name: "Retained source", cwd: "/workspace/review" }).returning();
      await db.update(issues).set({ projectId: inside, projectWorkspaceId: source!.id, updatedAt: earlier,
        workspaceSelection: { version: 1, source: "explicit", selection: { kind: "configured_source",
          projectWorkspaceId: source!.id, mode: "managed_isolated" } } }).where(eq(issues.id, issueId));
    }
    if (change === "repaired") await restore();
    if (change === "no access") await revoke();
    if (change === "pending approval") {
      // Production runs the stranded pass separately from the action/wake pass.
      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true });
      const [held] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect(held).toMatchObject({ ownerAgentId: makerId, status: "active" });
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId))).toHaveLength(0);
      const approval = await approvalService(db).create(companyId, { type: "hire_agent", status: "pending", requestedByUserId: userId, payload: {} });
      await issueApprovalService(db).link(issueId, approval!.id, { userId });
    }
    const sweep = () => heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await sweep();
    await sweep();
    const [current] = await db.select().from(issues).where(eq(issues.id, issueId));
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    if (change !== "repaired") expect(actions).toHaveLength(1);
    expect(current?.assigneeAgentId).toBe(reviewer);
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const aboutTask = async (view: "mine" | "company") => (await attentionService(db).list(companyId, { userId, view })).items
      .filter(item => JSON.stringify(item).includes(issueId));
    const cards = await aboutTask("company");
    const mine = await aboutTask("mine");
    const presentation = await taskInterruptionPresentation(db, current!);
    const attention = (await issueService(db).listBlockerAttention(companyId, [current!])).get(issueId);
    const queued = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wakes[0]!.id)))[0]!;
    return { companyId, issueId, reviewer, makerId, originId, action: actions[0]!, comments, wakes, cards, mine, presentation, attention,
      sweep, restore, revoke, queued, aboutTask, editorId, editorOriginId };
  }

  it.each([
    ["creator", mismatch, true, true], ["creator", denied, false, false], ["assigner", mismatch, false, false],
  ] as const)("reaches the %s after %s on its own task exactly once", async (maker, code, blocked, oldRun) => {
    const f = await recover(maker, code, blocked, oldRun);
    expect.soft(f.action).toMatchObject({ kind: "stranded_assigned_issue", cause: code, ownerType: "agent", ownerAgentId: f.makerId, status: "active" });
    expect.soft(f.action.nextAction).toMatch(/Reviewer may work only in .*Allowed.*outside.*reassign.*cancel/is);
    expect.soft(f.action.nextAction).not.toMatch(/retry/i);
    expect.soft([...f.cards, ...f.mine].map(c => c.sourceKind)).toEqual([]);
    expect.soft(f.attention?.state).toBe("covered");
    expect.soft(f.comments.map(c => c.body).join(" ")).not.toMatch(/tried to (start|continue)|press retry/i);
    expect.soft(f.presentation?.canRetry).not.toBe(true);
    expect(f.wakes).toMatchObject([{ agentId: f.makerId, reason: "issue_blocker_stalled", status: "queued",
      payload: { issueId: f.originId, recoveryActionId: f.action.id } }]);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, f.wakes[0]!.id));
    const context = run!.contextSnapshot;
    expect(await verifyBlockerStallWake(db, { companyId: f.companyId, issueId: f.originId,
      requestedByActorType: "system", contextSnapshot: context })).toBe(true);
    expect(await verifyBlockerStallWake(db, { companyId: f.companyId, issueId: randomUUID(),
      requestedByActorType: "system", contextSnapshot: context })).toBe(false);
    const prompt = renderPaperclipWakePrompt(await buildPaperclipWakePayload({ db, companyId: f.companyId,
      agentId: f.makerId, runId: run!.id, contextSnapshot: context! }));
    expect(prompt).toContain(f.action.nextAction);
    expect(prompt).not.toMatch(/needs user input|next action for a user|its Retry|hand it back to|fix the underlying problem/i);
  });

  it.each(["terminated", "none", "closed", "person assigned"] as const)("gives a final explanation without Retry when maker is %s", async maker => {
    const f = await recover(maker, mismatch);
    expect(f.action).toMatchObject({ ownerType: "board", ownerAgentId: null });
    expect.soft(f.action.nextAction).toMatch(/refused again.*reassign.*cancel/is);
    expect.soft(f.action.nextAction).not.toMatch(/retry/i);
    expect.soft(f.comments.map(c => c.body).join(" ")).toContain("refused again");
    expect(f.comments).toMatchObject([{ metadata: { recoveryResponsibility: "user" } }]);
    expect.soft(f.cards.map(c => c.sourceKind)).toEqual(["recovery_action"]);
    expect.soft(f.presentation?.canRetry).not.toBe(true);
    expect(f.wakes).toHaveLength(0);
  });

  it("does not expose private boundary project names in task notices or wakes", async () => {
    const f = await recover("creator", mismatch, false, false, true);
    expect(f.action.ownerAgentId).toBe(f.makerId);
    expect(JSON.stringify([f.action.nextAction, f.comments, f.wakes])).not.toContain("Allowed");
  });

  it("keeps a private refusal out of the origin reader's run while delivering it to the authorized maker", async () => {
    const f = await recover("creator", mismatch, false, false, false, "private task");
    const run = await f.queued();
    const userId = randomUUID(), now = new Date();
    await db.insert(authUsers).values({ id: userId, name: "Reader", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" });
    const actor = { type: "board" as const, source: "session" as const, userId, companyIds: [f.companyId], isInstanceAdmin: false };
    const access = authorizationService(db);
    const read = (issueId: string) => access.decide({ actor, action: "issue:read", resource: { type: "issue", companyId: f.companyId, issueId } });
    expect(await read(f.originId)).toMatchObject({ allowed: true });
    expect(await read(f.issueId)).toMatchObject({ allowed: false, reason: "deny_issue_private" });
    const app = express();
    app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api", agentRoutes(db));
    const response = await request(app).get(`/api/heartbeat-runs/${run.id}`).expect(200);
    expect(response.body.issueId).toBe(f.originId);
    const identifier = `T${f.companyId.slice(0, 7)}-2`;
    const activity = await db.select().from(activityLog).where(eq(activityLog.entityId, f.originId));
    for (const stored of [response.body, run.contextSnapshot, f.wakes[0]!.payload, activity]) {
      expect.soft(JSON.stringify(stored)).not.toContain("Outside review");
      expect.soft(JSON.stringify(stored)).not.toContain(identifier);
      expect.soft(JSON.stringify(stored)).not.toContain(f.action.nextAction);
    }
    expect.soft(run.contextSnapshot?.blockerStall).toEqual({ stalledIssueId: f.issueId, recoveryAction: { id: f.action.id } });
    const scope = { companyId: f.companyId, agentId: f.makerId, issueId: f.originId, runId: run.id };
    const paperclipWake = await buildPaperclipWakePayload({ db, ...scope, contextSnapshot: run.contextSnapshot! });
    const prompt = renderPaperclipWakePrompt(paperclipWake);
    expect.soft(prompt).toContain(f.issueId);
    expect(prompt).toMatch(/refused again.*reassign.*cancel/is);
    const contextSnapshot = await preparedContextSnapshot(db, { ...run.contextSnapshot, paperclipWake }, scope);
    await db.update(heartbeatRuns).set({ contextSnapshot }).where(eq(heartbeatRuns.id, run.id));
    const prepared = await request(app).get(`/api/heartbeat-runs/${run.id}`).expect(200);
    expect.soft(prepared.text).not.toContain("Outside review");
    expect.soft(prepared.text).not.toContain(identifier);
    expect.soft(prepared.text).not.toContain("refused again");
    expect(renderPaperclipWakePrompt(paperclipWake)).toBe(prompt);
  });

  it("hands the refusal to the board when the receiving run can read only its own task", async () => {
    const f = await recover("creator", mismatch);
    const run = await f.queued();
    const executionPolicy = { authorizationPolicy: {
      trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", companyId: f.companyId, issueIds: [f.originId] },
    } };
    await db.update(issues).set({ executionPolicy }).where(eq(issues.id, f.originId));
    await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, run.id));
    await resolveAndRetainRunTrustPreset(db, { companyId: f.companyId, runId: run.id, agentId: f.makerId,
      issue: { companyId: f.companyId, executionPolicy } });
    // A later policy change cannot broaden the actual run's retained authorization.
    await db.update(issues).set({ executionPolicy: null }).where(eq(issues.id, f.originId));
    const contextSnapshot = (await f.queued()).contextSnapshot!;
    const actor = { type: "agent" as const, agentId: f.makerId, companyId: f.companyId, runId: run.id, onBehalfOfUserId: run.responsibleUserId };
    const access = authorizationService(db);
    const read = (issueId: string) => access.decide({ actor, action: "issue:read", resource: { type: "issue", companyId: f.companyId, issueId } });
    expect(await read(f.originId)).toMatchObject({ allowed: true });
    expect(await read(f.issueId)).toMatchObject({ allowed: false, reason: "deny_low_trust_boundary" });
    const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.makerId, runId: run.id, contextSnapshot });
    expect.soft(payload?.blockerStall).toBeNull();
    expect.soft(renderPaperclipWakePrompt(payload)).not.toContain("refused again");
    await f.sweep();
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.action.id));
    expect.soft(action).toMatchObject({ status: "active", ownerType: "board", ownerAgentId: null });
    expect((await f.aboutTask("company")).map(item => item.sourceKind)).toEqual(["recovery_action"]);
  });

  it("settles the refusal when another agent takes the task", async () => {
    const f = await recover("creator", mismatch);
    await db.update(issues).set({ assigneeAgentId: f.makerId }).where(eq(issues.id, f.issueId));
    await f.sweep();
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.action.id));
    expect(action?.status).toBe("resolved");
  });

  it("does not leave the work on a maker whose originating task has closed", async () => {
    const f = await recover("creator", mismatch);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.originId));
    await f.sweep();
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.action.id));
    expect(action).toMatchObject({ status: "active", ownerType: "board", ownerAgentId: null });
    expect(action?.nextAction).toMatch(/refused again.*reassign.*cancel/is);
  });

  it.each(["assign", "handoff", "no access"] as const)("does not revive the creator after %s", async change => {
    const f = await recover("creator", denied, false, false, false, change);
    expect(f.action).toMatchObject({ ownerType: "board", ownerAgentId: null });
    expect(f.wakes.filter(w => w.agentId === f.makerId)).toHaveLength(0);
    expect(f.cards.map(c => c.sourceKind)).toEqual(["recovery_action"]);
  });

  it.each(["edit", "patch assignment", "legacy edit", "legacy assignment"] as const)("routes to the actual maker after an issue update: %s", async change => {
    const f = await recover("creator", denied, false, false, false, change);
    const unchanged = change === "edit" || change === "legacy edit";
    const agentId = unchanged ? f.makerId : f.editorId;
    const issueId = unchanged ? f.originId : f.editorOriginId;
    expect.soft(f.action).toMatchObject({ status: "active", ownerType: "agent", ownerAgentId: agentId });
    expect(f.wakes.filter(w => w.reason === "issue_blocker_stalled")).toMatchObject([{ agentId, payload: { issueId } }]);
  });

  it("keeps a maker refusal through a pending approval and resolves it only when the grant is restored", async () => {
    const f = await recover("creator", denied, false, false, false, "pending approval");
    expect.soft(f.action).toMatchObject({ status: "active", ownerAgentId: f.makerId });
    expect(f.wakes).toMatchObject([{ reason: "issue_blocker_stalled", agentId: f.makerId, payload: { issueId: f.originId } }]);
    const run = await f.queued();
    const build = () => buildPaperclipWakePayload({ db, companyId: f.companyId, runId: run.id, agentId: f.makerId, contextSnapshot: run.contextSnapshot! });
    expect(renderPaperclipWakePrompt(await build())).toContain(f.action.nextAction);
    await f.restore();
    await f.sweep();
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.action.id));
    expect(action?.status).toBe("resolved");
    expect((await build())?.blockerStall).toBeNull();
    expect(await issueApprovalService(db).listApprovalsForIssue(f.issueId)).toMatchObject([{ status: "pending" }]);
  });

  it.each(["release checkout", "origin scope"] as const)("routes to the board instead of reviving a maker after %s", async change => {
    const f = await recover("creator", denied, false, false, false, change);
    expect.soft(f.action).toMatchObject({ ownerType: "board", ownerAgentId: null });
    expect.soft(f.wakes.filter(w => w.agentId === f.makerId)).toHaveLength(0);
    expect(f.cards.map(c => c.sourceKind)).toEqual(["recovery_action"]);
  });

  it("keeps the proven maker for a checkout that did not change ownership", async () => {
    const f = await recover("creator", denied, false, false, false, "same owner checkout");
    expect(f.action).toMatchObject({ ownerType: "agent", ownerAgentId: f.makerId });
    expect(f.wakes.filter(w => w.agentId === f.makerId)).toHaveLength(1);
  });

  it.each(["issue scope", "source scope"] as const)("retains a real workspace refusal under the effective %s until repaired", async change => {
    const f = await recover("creator", denied, false, false, false, change);
    expect(f.action).toMatchObject({ status: "active", cause: denied, ownerType: "agent", ownerAgentId: f.makerId });
    expect(f.wakes.filter(w => w.agentId === f.makerId)).toHaveLength(1);
    expect.soft(f.presentation?.canRetry).not.toBe(true);
    await db.update(issues).set({ executionPolicy: null }).where(eq(issues.id, f.issueId));
    await db.update(projects).set({ executionWorkspacePolicy: null }).where(eq(projects.companyId, f.companyId));
    await f.sweep();
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.action.id));
    expect(action?.status).toBe("resolved");
  });

  it.each([denied, mismatch])("does not ask anyone to cancel a repaired %s assignment", async code => {
    const f = await recover("creator", code, false, false, false, "repaired");
    expect(f.wakes.filter(w => w.agentId === f.makerId)).toHaveLength(0);
    expect(f.action?.cause).not.toBe(code);
    expect(JSON.stringify(f.comments)).not.toContain("refused again");
    expect(f.presentation?.canRetry).toBe(true);
  });

  it.each(["reassigned", "origin closed", "no access", "repaired"] as const)("drops a queued instruction after %s, including on a carried retry", async change => {
    const f = await recover("creator", denied);
    const run = await f.queued();
    if (change === "reassigned") await db.update(issues).set({ assigneeAgentId: f.makerId }).where(eq(issues.id, f.issueId));
    if (change === "origin closed") await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.originId));
    if (change === "no access") await f.revoke();
    if (change === "repaired") await f.restore();
    for (const snapshot of [run.contextSnapshot!, { ...run.contextSnapshot, retryOfRunId: run.id }]) {
      const contextSnapshot = { ...snapshot, paperclipAgentMessage: { text: "Keep the separate request" } };
      const payload = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.makerId, runId: run.id, contextSnapshot });
      expect(renderPaperclipWakePrompt(payload)).toContain("Keep the separate request");
      expect.soft(payload?.blockerStall).toBeNull();
      expect.soft(renderPaperclipWakePrompt(payload)).not.toContain("refused again");
      expect.soft(await verifyBlockerStallWake(db, { companyId: f.companyId, issueId: f.originId, requestedByActorType: "system", contextSnapshot })).toBe(false);
    }
    await f.sweep();
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.action.id));
    if (change === "reassigned" || change === "repaired") expect(action?.status).toBe("resolved");
    else expect(action?.ownerType).toBe("board");
  });

  it("keeps the refusal until the selected workspace project also becomes readable", async () => {
    const f = await recover("creator", denied, false, false, false, "retained source");
    const run = await f.queued();
    const payload = () => buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.makerId,
      runId: run.id, contextSnapshot: run.contextSnapshot! });
    expect(renderPaperclipWakePrompt(await payload())).toContain("refused again");
    await f.restore();
    expect((await payload())?.blockerStall).toBeNull();
    await f.sweep();
    const [resolved] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.action.id));
    expect(resolved?.status).toBe("resolved");
  });

  it("hands a failed maker delivery to the board after three failed runs, not before", async () => {
    const f = await recover("creator", mismatch);
    const run = await f.queued();
    const failed = { status: "failed", errorCode: "setup_failed", finishedAt: new Date() };
    await db.update(agentWakeupRequests).set({ status: "failed" }).where(eq(agentWakeupRequests.id, f.wakes[0]!.id));
    await db.update(heartbeatRuns).set(failed).where(eq(heartbeatRuns.id, run.id));
    const retry = () => db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.makerId, issueId: f.originId,
      contextSnapshot: { ...run.contextSnapshot, retryOfRunId: run.id }, ...failed });
    await retry();
    await f.sweep();
    expect(await f.aboutTask("company")).toHaveLength(0);
    await retry();
    await f.sweep();
    await f.sweep();
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.action.id));
    expect(action).toMatchObject({ ownerType: "board", ownerAgentId: null, status: "active" });
    expect((await f.aboutTask("company")).map(c => c.sourceKind)).toEqual(["recovery_action"]);
  });

  it("keeps the existing secret binding refusal", async () => {
    const f = await recover("none", "binding_not_allowed");
    expect(f.action.ownerType).toBe("board");
    expect(f.comments.map(c => c.body).join(" ")).toContain("refused again");
    expect(f.cards.filter(c => c.sourceKind === "recovery_action")).toHaveLength(1);
  });
});
