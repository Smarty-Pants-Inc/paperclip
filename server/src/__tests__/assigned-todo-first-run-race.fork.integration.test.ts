import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterEach, expect, it } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, heartbeatRuns, issues } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { assignedWorkSweep, ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/assigned-work-sweep.js";
import { recoveryService } from "../services/recovery/service.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";

// Fork: an assigned todo gets its first run from its assigner's wake. The recovery sweep starts it only when that wake
// was lost, and every server sweeps the same task at the same moment. There are two sweeps, and both wait for that wake.
// Real PostgreSQL, the real queue, claim and sweeps.
// The first run is held where the faults happened: claimed, but not yet registered by the server that executes it, with
// its task still todo. A wake that lands then finds no run to join, so it queues a second one.
describeAttentionEmbeddedPostgres("first run of an assigned todo (fork)", () => {
  const h = createAttentionServiceHarness();
  const cleanups: Array<() => Promise<unknown>> = [];
  afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

  async function seed(ageMs: number) {
    const { companyId, workerId: assignerId, reviewerId: assigneeId } = await h.seedCompany("FR");
    const userId = randomUUID();
    await h.db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await h.db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active",
      membershipRole: "owner" });
    await h.db.update(companies).set({ defaultResponsibleUserId: userId, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    await h.db.update(agents).set({ adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('first run')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } } }).where(inArray(agents.id, [assignerId, assigneeId]));
    const assignedAt = new Date(Date.now() - ageMs);
    const issueId = await h.insertIssue({ companyId, identifier: "FR-1", title: "Delegated task", status: "todo",
      assigneeAgentId: assigneeId, responsibleUserId: userId, createdAt: assignedAt, updatedAt: assignedAt });

    let claimed!: () => void, letRun!: () => void;
    const firstClaim = new Promise<void>(resolve => { claimed = resolve; });
    const mayRun = new Promise<void>(resolve => { letRun = resolve; });
    const server = () => heartbeatService(h.db, { beforeRunAttempt: async () => { claimed(); await mayRun; } });
    const heartbeat = server();
    const runs = () => h.db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    /** Once the task has a run, its first one is claimed and held. */
    const settled = async () => { if ((await runs()).some(run => !["succeeded", "failed"].includes(run.status))) await firstClaim; };
    cleanups.push(async () => { letRun(); await drainHeartbeatRunsToQuiescence(h.db, heartbeat); });
    /** What create_task sends once the task it made is committed. */
    const assignerWake = async () => {
      await heartbeat.wakeup(assigneeId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId, mutation: "create_child" }, idempotencyKey: `create-task:${issueId}`,
        requestedByActorType: "agent", requestedByActorId: assignerId,
        contextSnapshot: { issueId, source: "paperclip_runner.create_task" } });
      await settled();
    };
    /** One server's sweep, held after its last read said that the task never ran, before the queue takes its wake. */
    const heldSweep = () => {
      let ready!: () => void, go!: () => void;
      const hasRead = new Promise<void>(resolve => { ready = resolve; });
      const released = new Promise<void>(resolve => { go = resolve; });
      const pass = recoveryService(h.db, { enqueueWakeup: async (agentId, opts) => {
        ready();
        await released;
        return server().wakeup(agentId, opts);
      } }).reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true });
      cleanups.push(async () => { go(); await pass; });
      return { hasRead, finish: async () => { go(); const result = await pass; await settled(); return result.assignmentDispatched; } };
    };
    const sweep = async () => {
      const deadlines: number[] = [];
      const result = await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true,
        onDeferredDeadline: at => deadlines.push(at) });
      await settled();
      return { dispatched: result.assignmentDispatched, deadlines };
    };
    /** The other sweep, which continues any assigned task that has no run and no wake. */
    const assignedWork = async (beforeWake?: () => Promise<unknown>, afterWake?: () => void) => {
      const deadlines: number[] = [];
      const check = await assignedWorkSweep(h.db, { enqueueWakeup: async (agentId, opts) => {
        await beforeWake?.();
        const run = await heartbeat.wakeup(agentId, opts);
        afterWake?.();
        return run;
      } }).checkIssue({ companyId, issueId, onDeferredDeadline: at => deadlines.push(at) });
      await settled();
      return { check, deadlines };
    };
    /** What the task's history says about being continued without a person. */
    const continuedLines = () => h.db.select({ details: activityLog.details }).from(activityLog).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityId, issueId), eq(activityLog.action, ASSIGNED_WORK_CONTINUED_ACTION)));
    /** The task was made long ago. Its assignment is its last change, and counts up its version as the database does. */
    const assignedAgo = async (ms: number) => {
      const at = new Date(Date.now() - ms);
      await h.db.update(issues).set({ updatedAt: at, statusVersion: sql`${issues.statusVersion} + 1` }).where(eq(issues.id, issueId));
      return at;
    };
    /** The assigner worked on the task before, half an hour ago, and then handed it over. */
    const ranForAssigner = async (status: string) => {
      const at = new Date(Date.now() - 30 * 60_000);
      await h.db.insert(heartbeatRuns).values({ companyId, agentId: assignerId, status, invocationSource: "assignment",
        startedAt: at, finishedAt: at, createdAt: at, updatedAt: at, ...(status === "failed" ? { errorCode: "process_lost" } : {}),
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    };
    /** The runs of the agent that has the task now. */
    const assigneeRuns = () => h.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, assigneeId)));
    return { companyId, assigneeId, issueId, assignedAt, heartbeat, runs, settled, assignerWake, heldSweep, sweep, assignedWork,
      continuedLines, assignedAgo, ranForAssigner, assigneeRuns };
  }

  it("gives one run when a sweep passes between an assignment and its assigner's wake", async () => {
    const f = await seed(0);
    const { deadlines } = await f.sweep();
    await f.assignerWake();
    expect(await f.runs()).toHaveLength(1);
    // The sweep looks again by itself, in case the wake was lost.
    expect(deadlines).toHaveLength(1);
    expect(deadlines[0]).toBeGreaterThan(f.assignedAt.getTime());
    expect((await f.sweep()).dispatched).toBe(0);
    expect(await f.runs()).toHaveLength(1);
  }, 120_000);

  it("still starts a task once when its assigner's wake was lost", async () => {
    const f = await seed(0);
    const { deadlines } = await f.sweep();
    expect(await f.runs()).toHaveLength(0);
    // The deadline the sweep asked for arrives with no wake.
    const waited = deadlines[0]! - f.assignedAt.getTime();
    await f.assignedAgo(waited);
    expect((await f.sweep()).dispatched).toBe(1);
    expect((await f.sweep()).dispatched).toBe(0);
    expect(await f.runs()).toHaveLength(1);
  }, 120_000);

  it("gives one run when five servers sweep the same task at the same moment", async () => {
    const f = await seed(10 * 60_000);
    const sweeps = Array.from({ length: 5 }, () => f.heldSweep());
    await Promise.all(sweeps.map(sweep => sweep.hasRead));
    const [first, ...others] = sweeps;
    const dispatched = [await first!.finish(), ...await Promise.all(others.map(sweep => sweep.finish()))];
    expect(await f.runs()).toHaveLength(1);
    expect(dispatched).toEqual([1, 0, 0, 0, 0]);
  }, 120_000);

  it("gives one run when the assigner's wake lands after a sweep's last read", async () => {
    const f = await seed(10 * 60_000);
    const sweep = f.heldSweep();
    await sweep.hasRead;
    await f.assignerWake();
    const dispatched = await sweep.finish();
    expect(await f.runs()).toHaveLength(1);
    expect(dispatched).toBe(0);
  }, 120_000);

  it("gives one run when the assigner's wake lands before the assigned-work sweep's own", async () => {
    const f = await seed(10 * 60_000);
    const { check } = await f.assignedWork(f.assignerWake);
    expect(check?.verdict).toMatchObject({ kind: "violation", reason: "no_pending_path" });
    expect(await f.runs()).toHaveLength(1);
    // The task is running, so its history must not say that it could not start.
    expect(check?.outcome).toBe("changed");
    expect(await f.continuedLines()).toEqual([]);
  }, 120_000);

  it.each(["todo", "in_progress"])("gives one run, and no line about an interruption, when a %s task made long ago is assigned now", async status => {
    const f = await seed(60 * 60_000);
    await h.db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
    const assignedAt = await f.assignedAgo(0);
    const swept = await f.sweep();
    const { check, deadlines } = await f.assignedWork();
    expect(await f.runs()).toHaveLength(0);
    expect({ dispatched: swept.dispatched, outcome: check?.outcome }).toEqual({ dispatched: 0, outcome: "settling" });
    // It looks again by itself soon, in case the wake was lost.
    expect(deadlines).toHaveLength(1);
    expect(deadlines[0]! - assignedAt.getTime()).toBeGreaterThan(0);
    expect(deadlines[0]! - assignedAt.getTime()).toBeLessThanOrEqual(30_000);
    await f.assignerWake();
    await f.assignedWork();
    expect(await f.runs()).toHaveLength(1);
    expect(await f.continuedLines()).toEqual([]);
  }, 120_000);

  it.each(["todo", "in_progress"])("starts a %s task made long ago once when its assigner's wake was lost", async status => {
    const f = await seed(60 * 60_000);
    await h.db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
    const assignedAt = await f.assignedAgo(0);
    const { deadlines } = await f.assignedWork();
    expect(await f.runs()).toHaveLength(0);
    // The deadline the sweep asked for arrives with no wake.
    await f.assignedAgo(deadlines[0]! - assignedAt.getTime());
    expect((await f.assignedWork()).check?.outcome).toBe("repaired");
    await f.assignedWork();
    await f.sweep();
    expect(await f.runs()).toHaveLength(1);
    // Nothing was interrupted: this is the task's first start.
    expect((await f.continuedLines()).map(line => line.details)).toMatchObject([{ outcome: "queued",
      message: "Started automatically. Nothing was running or scheduled, so Paperclip queued the task for its agent." }]);
  }, 120_000);

  it.each(["stranded", "assigned-work"])("starts a task whose wake was lost also while a person keeps editing it (%s sweep)", async which => {
    const f = await seed(60 * 60_000);
    const assignedAt = await f.assignedAgo(0);
    const look = () => which === "stranded" ? f.sweep() : f.assignedWork();
    await look();
    while ((await f.runs()).length === 0 && Date.now() - assignedAt.getTime() < 40_000) {
      await issueService(h.db).update(f.issueId, { title: `Delegated task, edited at ${Date.now()}` });
      await look();
      await new Promise(resolve => setTimeout(resolve, 1_000));
    }
    expect(await f.runs()).toHaveLength(1);
    expect(Date.now() - assignedAt.getTime()).toBeLessThan(25_000);
  }, 120_000);

  it("keeps the line of a sweep's own start when an error follows it", async () => {
    const f = await seed(10 * 60_000);
    const { check } = await f.assignedWork(undefined, () => { throw new Error("the dispatch after the saved wake failed"); });
    expect(check?.outcome).toBe("enqueue_refused");
    expect(await f.runs()).toHaveLength(1);
    expect(await f.continuedLines()).toHaveLength(1);
  }, 120_000);

  it.each(["todo", "in_progress"])("gives one run when five servers sweep a handed-over %s task whose last run failed", async status => {
    const f = await seed(60 * 60_000);
    await f.ranForAssigner("failed");
    await h.db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
    const sweeps = Array.from({ length: 5 }, () => f.heldSweep());
    await Promise.all(sweeps.map(sweep => sweep.hasRead));
    await sweeps[0]!.finish();
    await Promise.all(sweeps.slice(1).map(sweep => sweep.finish()));
    expect(await f.assigneeRuns()).toHaveLength(1);
  }, 120_000);

  it("gives a handed-over task one run when the assigner's wake lands after a sweep's last read", async () => {
    const f = await seed(60 * 60_000);
    await f.ranForAssigner("failed");
    const sweep = f.heldSweep();
    await sweep.hasRead;
    await f.assignerWake();
    await sweep.finish();
    expect(await f.assigneeRuns()).toHaveLength(1);
  }, 120_000);

  it.each([["todo", "succeeded"], ["todo", "failed"], ["in_progress", "succeeded"], ["in_progress", "failed"]])(
    "gives the new agent one run when a %s task whose last run %s is handed over", async (status, lastRun) => {
    const f = await seed(60 * 60_000);
    await f.ranForAssigner(lastRun);
    await h.db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
    await f.assignedAgo(0);
    const before = await f.runs();
    const swept = await f.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId,
      skipRelatedRecovery: true, onDeferredDeadline: () => undefined });
    const { check } = await f.assignedWork();
    expect(await f.runs()).toEqual(before);
    expect({ issueIds: swept.issueIds, outcome: check?.outcome }).toEqual({ issueIds: [], outcome: "settling" });
    await f.assignerWake();
    await f.assignedWork();
    expect(await f.assigneeRuns()).toHaveLength(1);
    expect(await f.continuedLines()).toEqual([]);
  }, 120_000);

  it("starts a handed-over task once when its assigner's wake was lost", async () => {
    const f = await seed(60 * 60_000);
    await f.ranForAssigner("succeeded");
    const assignedAt = await f.assignedAgo(0);
    const { deadlines } = await f.assignedWork();
    await f.assignedAgo(deadlines[0]! - assignedAt.getTime());
    expect((await f.assignedWork()).check?.outcome).toBe("repaired");
    await f.assignedWork();
    await f.sweep();
    expect(await f.assigneeRuns()).toHaveLength(1);
    expect(JSON.stringify(await f.continuedLines())).not.toContain("interruption");
  }, 120_000);
});
