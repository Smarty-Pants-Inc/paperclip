import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/index.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { companyService } from "../services/companies.js";
import { heartbeatService } from "../services/heartbeat.js";
import { PROVIDER_QUOTA_MONITOR_SERVICE_NAME } from "@paperclipai/shared";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;
if (!recoveryPostgresSupport.supported) console.warn(`Skipping paused monitor wait tests: ${recoveryPostgresSupport.reason}`);

/**
 * A pause of every agent (POST /api/agents/:id/pause) turned in-progress tasks
 * that were only waiting on a check their agent had scheduled into
 * board-owned `stranded_assigned_issue` blocks. The resume brought none of
 * them back, and their due checks never fired.
 *
 * The fixture is such a task: status in_progress, no live run, latest run
 * native + succeeded by the assignee, monitorNextCheckAt in the future. Pause
 * and resume use the same lifecycle service calls as the routes
 * (agents.ts `/agents/:id/pause` and `/resume`).
 */
describePostgres("a task waiting on its own scheduled check across a pause and resume", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let lifecycle: ReturnType<typeof createAgentLifecycle>;
  let lifecycleWorker: ReturnType<typeof configureAgentLifecycle>;
  const adapterType = "codex_local";
  const dispatched: string[] = [];
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("heartbeat-paused-monitor-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-paused-monitor-"));
    process.env.PAPERCLIP_HOME = home;
    heartbeat = heartbeatService(db);
    lifecycle = createAgentLifecycle(db, { cancelWorkForScope: scope => heartbeat.cancelBudgetScopeWork(scope) });
    // The server's lifecycle worker finishes each pause/resume transition.
    lifecycleWorker = configureAgentLifecycle(db, { requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" });
    registerServerAdapter({
      type: adapterType, supportsLocalAgentJwt: false,
      execute: async input => {
        dispatched.push(input.runId);
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
    });
  }, 240_000);

  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await lifecycleWorker?.stop();
    unregisterServerAdapter(adapterType);
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function seed(checkInMs: number, opts: { monitor?: Record<string, unknown>; attemptCount?: number } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const userId = `monitor-user-${companyId}`;
    const finishedAt = new Date(Date.now() - 2 * 60_000);
    const checkAt = new Date(Date.now() + checkInMs);
    await db.insert(authUsers).values({ id: userId, name: "Board user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paused monitor fixture", issuePrefix: `M${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Morgan", adapterType, adapterConfig: {}, status: "idle" });
    await db.insert(issues).values({
      id: issueId, companyId, title: "Waiting on a check I scheduled", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, issueNumber: 1, monitorNextCheckAt: checkAt, monitorAttemptCount: opts.attemptCount ?? 0,
      executionPolicy: { mode: "normal", commentRequired: true, stages: [],
        monitor: { nextCheckAt: checkAt.toISOString(), notes: "check", ...opts.monitor } },
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "succeeded", runtimeMode: "native", invocationSource: "automation",
      contextSnapshot: { issueId }, startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt,
      resultJson: { stopReason: "completed" },
    });
    return { companyId, agentId, issueId, runId, checkAt };
  }

  async function pause(agentId: string) {
    // POST /api/agents/:id/pause
    await lifecycle.pauseAgent(agentId);
    await heartbeat.cancelActiveForAgent(agentId);
    await lifecycleWorker.process(agentId);
  }

  async function resume(agentId: string) {
    // POST /api/agents/:id/resume
    await lifecycle.resumeAgent(agentId);
    await lifecycleWorker.process(agentId);
  }

  async function snapshot(label: string, f: Awaited<ReturnType<typeof seed>>) {
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const actions = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId));
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const row = {
      step: label,
      agent: `${agent.status}/${agent.lifecycleState} holds=${JSON.stringify(agent.lifecycleHolds)}`,
      issue: issue.status,
      monitorNextCheckAt: issue.monitorNextCheckAt?.toISOString() ?? null,
      recoveryActions: actions.map(a => `${a.kind}/${a.ownerType}/${a.status}`),
      comments: comments.map(c => c.body.slice(0, 90)),
      runs: runs.length,
      monitorActivity: (await db.select().from(activityLog).where(eq(activityLog.entityId, f.issueId)))
        .filter(a => a.action.startsWith("issue.monitor")).map(a => `${a.action}: ${String((a.details as Record<string, unknown> | null)?.reason ?? "")}`),
    };
    console.log(`[paused-monitor] ${JSON.stringify(row)}`);
    return { issue, actions, runs, comments };
  }

  it("control: without a pause, the check fires once when it comes due", async () => {
    const f = await seed(60_000);
    await snapshot("0 seeded", f);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    expect((await snapshot("1 sweep before due", f)).issue.status).toBe("in_progress");
    const tick = await heartbeat.tickIssueMonitors(new Date(f.checkAt.getTime() + 1_000));
    await heartbeat.drainActiveRunExecutions();
    const after = await snapshot(`2 monitor tick after due ${JSON.stringify(tick)}`, f);
    expect(tick.triggered).toBe(1);
    expect(after.runs.length).toBeGreaterThan(1);
  }, 180_000);

  it("pause, recovery pass while paused, resume: the task keeps waiting and its check fires", async () => {
    const f = await seed(60_000);
    await snapshot("0 seeded", f);

    // POST /api/agents/:id/pause
    await lifecycle.pauseAgent(f.agentId);
    await heartbeat.cancelActiveForAgent(f.agentId);
    await lifecycleWorker.process(f.agentId);
    await snapshot("1 paused", f);

    // The pause's own status change hints an agent-scoped recovery pass
    // (agent-lifecycle.ts beforeStatusChange -> notifyAgentStatusDispatch).
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId: f.issueId });
    const paused = await snapshot("2 recovery pass while paused", f);

    // POST /api/agents/:id/resume
    await lifecycle.resumeAgent(f.agentId);
    await lifecycleWorker.process(f.agentId);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId: f.issueId });
    await snapshot("3 resumed + recovery pass", f);

    const tick = await heartbeat.tickIssueMonitors(new Date(f.checkAt.getTime() + 1_000));
    await heartbeat.drainActiveRunExecutions();
    const after = await snapshot(`4 monitor tick after due ${JSON.stringify(tick)}`, f);

    expect(paused.issue.status).toBe("in_progress");
    expect(paused.actions).toHaveLength(0);
    expect(after.issue.status).toBe("in_progress");
    expect(tick.triggered).toBe(1);
  }, 180_000);

  it("pause with no recovery pass, check comes due while paused, resume: the check is held, not lost", async () => {
    const f = await seed(60_000);
    await lifecycle.pauseAgent(f.agentId);
    await heartbeat.cancelActiveForAgent(f.agentId);
    await lifecycleWorker.process(f.agentId);
    const dueTick = await heartbeat.tickIssueMonitors(new Date(f.checkAt.getTime() + 1_000));
    await heartbeat.drainActiveRunExecutions();
    await snapshot(`1 paused, monitor tick after due ${JSON.stringify(dueTick)}`, f);
    await lifecycle.resumeAgent(f.agentId);
    await lifecycleWorker.process(f.agentId);
    const tick = await heartbeat.tickIssueMonitors(new Date(f.checkAt.getTime() + 6 * 60_000));
    await heartbeat.drainActiveRunExecutions();
    const after = await snapshot(`2 resumed, monitor tick ${JSON.stringify(tick)}`, f);
    expect(after.runs.length).toBeGreaterThan(1);
  }, 180_000);

  it("the same pause done as a company pause: the task keeps waiting and its check fires after resume", async () => {
    const f = await seed(60_000);
    const companiesSvc = companyService(db);
    await companiesSvc.update(f.companyId, { status: "paused" });
    await lifecycleWorker.process(f.agentId);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    const duringTick = await heartbeat.tickIssueMonitors(new Date(f.checkAt.getTime() + 1_000));
    const paused = await snapshot(`1 company paused, recovery pass, monitor tick after due ${JSON.stringify(duringTick)}`, f);
    await companiesSvc.update(f.companyId, { status: "active" });
    await lifecycleWorker.process(f.agentId);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    const tick = await heartbeat.tickIssueMonitors(new Date(f.checkAt.getTime() + 2_000));
    await heartbeat.drainActiveRunExecutions();
    const after = await snapshot(`2 company resumed, recovery pass, monitor tick ${JSON.stringify(tick)}`, f);
    expect(paused.issue.status).toBe("in_progress");
    expect(tick.triggered).toBe(1);
    expect(after.runs.length).toBeGreaterThan(1);
  }, 180_000);
  // Only the paused agent's wake waits. A deadline whose action belongs to the
  // Board stays scheduled and runs while the agent is still paused.
  it.each(["escalate_to_board", "create_recovery_issue"] as const)(
    "a person's pause holds only the wake: a %s deadline still comes due and runs", async recoveryPolicy => {
      const f = await seed(60_000);
      const timeoutAt = new Date(f.checkAt.getTime() + 120_000);
      await db.update(issues).set({ executionPolicy: { mode: "normal", commentRequired: true, stages: [],
        monitor: { nextCheckAt: f.checkAt.toISOString(), notes: "check", timeoutAt: timeoutAt.toISOString(), recoveryPolicy } } })
        .where(eq(issues.id, f.issueId));
      await pause(f.agentId);

      const dueTick = await heartbeat.tickIssueMonitors(new Date(f.checkAt.getTime() + 1_000));
      expect(dueTick).toEqual({ checked: 0, triggered: 0, skipped: 0 });
      expect(await heartbeat.nextIssueMonitorAt()).toBe(timeoutAt.getTime());

      const deadlineTick = await heartbeat.tickIssueMonitors(timeoutAt);
      await heartbeat.drainActiveRunExecutions();
      const after = await snapshot(`deadline ${recoveryPolicy} while paused ${JSON.stringify(deadlineTick)}`, f);
      // create_recovery_issue then wakes the recovery task's (paused) assignee;
      // that wake is refused as on the base, after the task exists.
      expect(deadlineTick).toMatchObject({ checked: 1, triggered: 0 });
      expect(after.issue.monitorNextCheckAt).toBeNull();
      const actions = (await db.select().from(activityLog).where(eq(activityLog.entityId, f.issueId))).map(a => a.action);
      expect(actions).toContain("issue.monitor_exhausted");
      if (recoveryPolicy === "escalate_to_board") {
        expect(actions).toContain("issue.monitor_escalated_to_board");
        expect(after.comments.length).toBeGreaterThan(0);
      } else {
        const children = await db.select().from(issues).where(eq(issues.originId, f.issueId));
        expect(children.filter(child => child.originKind === "stranded_issue_recovery")).toHaveLength(1);
      }
      await resume(f.agentId);
    }, 180_000);

  it("a person's pause does not hold a Board deadline whose attempts are used up", async () => {
    const f = await seed(60_000, { monitor: { maxAttempts: 1, recoveryPolicy: "escalate_to_board" }, attemptCount: 1 });
    await pause(f.agentId);
    const tick = await heartbeat.tickIssueMonitors(new Date(f.checkAt.getTime() + 1_000));
    const after = await snapshot(`attempts used up while paused ${JSON.stringify(tick)}`, f);
    expect(tick).toMatchObject({ checked: 1, skipped: 1 });
    expect(after.issue.monitorNextCheckAt).toBeNull();
    expect((await db.select().from(activityLog).where(eq(activityLog.entityId, f.issueId))).map(a => a.action))
      .toContain("issue.monitor_escalated_to_board");
    await resume(f.agentId);
  }, 180_000);

  // A provider-quota review monitor wakes the pending review participant, not
  // the assignee. The hold follows the agent the check would wake.
  it("a provider-quota review check is held by its paused reviewer, not by a paused assignee", async () => {
    const f = await seed(60_000, { monitor: { serviceName: PROVIDER_QUOTA_MONITOR_SERVICE_NAME } });
    const reviewerId = randomUUID();
    await db.insert(agents).values({ id: reviewerId, companyId: f.companyId, name: "Riley", adapterType, adapterConfig: {}, status: "idle" });
    await db.update(issues).set({ status: "in_review", executionState: {
      status: "pending", currentStageId: randomUUID(), currentStageIndex: 0, currentStageType: "review",
      currentParticipant: { type: "agent", agentId: reviewerId, userId: null },
      returnAssignee: { type: "agent", agentId: f.agentId, userId: null },
      reviewRequest: null, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null, monitor: null,
    } }).where(eq(issues.id, f.issueId));
    const dueAt = new Date(f.checkAt.getTime() + 1_000);

    await pause(reviewerId);
    expect(await heartbeat.tickIssueMonitors(dueAt)).toEqual({ checked: 0, triggered: 0, skipped: 0 });
    await resume(reviewerId);

    await pause(f.agentId);
    // The reviewer can run, so the check is selected for dispatch.
    expect((await heartbeat.tickIssueMonitors(dueAt)).checked).toBe(1);
    await heartbeat.drainActiveRunExecutions();
    await resume(f.agentId);
  }, 180_000);
});
