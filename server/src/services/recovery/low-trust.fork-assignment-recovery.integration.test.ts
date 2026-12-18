import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, projects,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { attentionService } from "../attention.js";
import { heartbeatService } from "../heartbeat.js";
import { assertLowTrustWorkspaceIsolation } from "../low-trust-runtime-containment.js";
import { ProjectAccessDeniedError } from "../project-access-denial.js";
import { assertTaskWorkspaceSourceProjectAccess } from "../task-workspace-access.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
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

  async function recover(maker: Maker, errorCode: string, blockedOrigin = false, oldRun = false) {
    const companyId = randomUUID(), creator = randomUUID(), reviewer = randomUUID(), userId = randomUUID();
    const makerId = maker === "assigner" ? randomUUID() : creator;
    const issueId = randomUUID(), parentId = randomUUID(), originId = randomUUID(), originRunId = randomUUID(), runId = randomUUID();
    const inside = randomUUID(), outside = randomUUID(), now = new Date(), earlier = new Date(Date.now() - 20 * 60_000);
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    await db.insert(companies).values({ id: companyId, name: "Assignment", issuePrefix: `T${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(projects).values([{ id: inside, companyId, name: "Allowed", status: "in_progress" },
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
    const [task] = await db.insert(issues).values({ id: issueId, companyId, projectId: outside, title: "Outside review", status: "in_progress",
      identifier: `T${companyId.slice(0, 7)}-2`, issueNumber: 2, assigneeAgentId: reviewer, responsibleUserId: userId,
      createdByAgentId: maker === "none" ? null : creator, parentId,
      originRunId: maker === "none" || maker === "assigner" ? null : originRunId, createdAt: earlier, updatedAt: earlier }).returning();
    if (blockedOrigin) await db.insert(issueRelations).values({ companyId, issueId, relatedIssueId: originId, type: "blocks" });
    if (maker === "assigner" || maker === "person assigned") await db.insert(activityLog).values({ companyId,
      ...(maker === "assigner" ? { actorType: "agent", actorId: makerId, agentId: makerId, runId: originRunId }
        : { actorType: "user", actorId: userId }), entityType: "issue", entityId: issueId, action: "issue.reassigned", createdAt: earlier,
      details: { previousAssigneeAgentId: creator, assigneeAgentId: reviewer, changed: true } });
    if (errorCode === mismatch) {
      await expect(assertLowTrustWorkspaceIsolation({ db, resolution: resolveCoreTrustPreset({ companyId, agent }), issue: task!,
        isolatedWorkspacesEnabled: true, effectiveExecutionWorkspaceMode: "isolated_workspace", selectedEnvironmentDriver: "plugin",
        adapterType: "paperclip_runner" })).rejects.toMatchObject({ status: 422, details: { code: errorCode } });
    } else if (errorCode === denied) {
      await expect(assertTaskWorkspaceSourceProjectAccess(db, { type: "agent", agentId: reviewer, companyId, onBehalfOfUserId: userId },
        companyId, outside)).rejects.toBeInstanceOf(ProjectAccessDeniedError);
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: reviewer, issueId, status: "failed", errorCode,
      runtimeMode: "legacy", invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      resultJson: { ...(oldRun ? {} : { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } }),
        ...(errorCode === denied ? { projectAccessDenied: { projectId: outside } } : {}) },
      startedAt: earlier, finishedAt: earlier, createdAt: earlier, updatedAt: earlier });
    const sweep = () => heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await sweep();
    await sweep();
    const [current] = await db.select().from(issues).where(eq(issues.id, issueId));
    const actions = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(actions).toHaveLength(1);
    expect(current?.assigneeAgentId).toBe(reviewer);
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const cards = (await attentionService(db).list(companyId, { userId })).items.filter(item => JSON.stringify(item).includes(issueId));
    const presentation = await taskInterruptionPresentation(db, current!);
    return { companyId, issueId, reviewer, makerId, originId, action: actions[0]!, comments, wakes, cards, presentation };
  }

  it.each([
    ["creator", mismatch, true, true], ["creator", denied, false, false], ["assigner", mismatch, false, false],
  ] as const)("reaches the %s after %s on its own task exactly once", async (maker, code, blocked, oldRun) => {
    const f = await recover(maker, code, blocked, oldRun);
    expect.soft(f.action).toMatchObject({ kind: "stranded_assigned_issue", cause: code, ownerType: "agent", ownerAgentId: f.makerId, status: "active" });
    expect.soft(f.action.nextAction).toMatch(/Reviewer may work only in .*Allowed.*outside.*reassign.*cancel/is);
    expect.soft(f.action.nextAction).not.toMatch(/retry/i);
    expect.soft(f.cards.map(c => c.sourceKind)).toEqual([]);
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
    const prompt = renderPaperclipWakePrompt(context);
    expect(prompt).toContain(f.action.nextAction);
    expect(prompt).not.toMatch(/needs user input|next action for a user|its Retry/i);
  });

  it.each(["terminated", "none", "closed", "person assigned"] as const)("gives a final explanation without Retry when maker is %s", async maker => {
    const f = await recover(maker, mismatch);
    expect(f.action).toMatchObject({ ownerType: "board", ownerAgentId: null });
    expect.soft(f.action.nextAction).toMatch(/refused again.*reassign.*cancel/is);
    expect.soft(f.action.nextAction).not.toMatch(/retry/i);
    expect.soft(f.comments.map(c => c.body).join(" ")).toContain("refused again");
    expect.soft(f.cards.map(c => c.sourceKind)).toEqual(["recovery_action"]);
    expect.soft(f.presentation?.canRetry).not.toBe(true);
    expect(f.wakes).toHaveLength(0);
  });

  it("keeps the existing secret binding refusal", async () => {
    const f = await recover("none", "binding_not_allowed");
    expect(f.action.ownerType).toBe("board");
    expect(f.comments.map(c => c.body).join(" ")).toContain("refused again");
    expect(f.cards.filter(c => c.sourceKind === "recovery_action")).toHaveLength(1);
  });
});
