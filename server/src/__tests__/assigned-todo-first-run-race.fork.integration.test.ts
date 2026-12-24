import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterEach, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, heartbeatRuns, issues } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { recoveryService } from "../services/recovery/service.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";

// Fork: an assigned todo gets its first run from its assigner's wake. The recovery sweep starts it only when that wake
// was lost, and every server sweeps the same task at the same moment. Real PostgreSQL, the real queue, claim and sweeps.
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
    const settled = async () => { if ((await runs()).length > 0) await firstClaim; };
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
    return { companyId, assigneeId, issueId, assignedAt, heartbeat, runs, settled, assignerWake, heldSweep, sweep };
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
    const past = new Date(Date.now() - waited);
    await h.db.update(issues).set({ createdAt: past, updatedAt: past }).where(eq(issues.id, f.issueId));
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
    const check = await assignedWorkSweep(h.db, { enqueueWakeup: async (agentId, opts) => {
      await f.assignerWake();
      return f.heartbeat.wakeup(agentId, opts);
    } }).checkIssue({ companyId: f.companyId, issueId: f.issueId });
    await f.settled();
    expect(check?.verdict).toMatchObject({ kind: "violation", reason: "no_pending_path" });
    expect(await f.runs()).toHaveLength(1);
  }, 120_000);
});
