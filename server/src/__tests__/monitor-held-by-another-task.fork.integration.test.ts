import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issues, nativeRunFinalizations, projects, type Db } from "@paperclipai/db";
import type { IssueExecutionMonitorPolicy } from "@paperclipai/shared";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { projectService } from "../services/projects.js";
import { boundRunIssueId } from "../services/run-task-binding.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { registerDeadlineWork } from "../services/deadline-work.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { describeEmbeddedPostgres, nativeRestartFixture, waitForCondition } from "./helpers/native-restart.js";

// An agent at work on one task (B) changes another task of its own (A), and that run takes A's execution lock. A's due
// check must not be merged into the run on B. The real scheduler, admission and release decide on real rows.
describeEmbeddedPostgres("a due check on a task that a run on another task holds", () => {
  const fixture = nativeRestartFixture();

  async function seed() {
    const { companyId, agentId } = fixture.current;
    const { db, issueId: b, runId } = await fixture.seedRun(randomUUID());
    const userId = randomUUID(), a = randomUUID();
    // The scheduler reads every due check, and the cases share one database.
    await db.update(issues).set({ monitorNextCheckAt: null, monitorWakeRequestedAt: null });
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    // The run on B is live on another server, so admission treats it as a live run, not as a zombie.
    await db.update(heartbeatRuns).set({ nativePhaseUpdatedAt: new Date(), contextSnapshot: { issueId: b, taskId: b } }).where(eq(heartbeatRuns.id, runId));
    await db.update(nativeRunFinalizations).set({ controllerBootId: randomUUID(), leaseOwner: "there", leaseExpiresAt: new Date(Date.now() + 60_000) })
      .where(eq(nativeRunFinalizations.runId, runId));
    await db.update(issues).set({ responsibleUserId: userId }).where(eq(issues.id, b));
    await db.insert(issues).values({ id: a, companyId, identifier: `NRR-${a}`, title: "Task with a check", status: "in_progress", priority: "medium",
      workMode: "standard", assigneeAgentId: agentId, responsibleUserId: userId });
    const due = new Date(Date.now() - 1_000);
    const heartbeat = heartbeatService(db);
    const task = async (id: string) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
    return {
      a, b, runId, due, db, heartbeat, task, userId,
      setCheck: (id: string, limits: Partial<IssueExecutionMonitorPolicy> = {}, attempts = 0, at = due) =>
        db.update(issues).set({
          monitorNextCheckAt: at, monitorWakeRequestedAt: null, monitorNotes: "Look again", monitorScheduledBy: "assignee", monitorAttemptCount: attempts,
          executionPolicy: { mode: "normal", commentRequired: true, stages: [],
            monitor: { nextCheckAt: at.toISOString(), notes: "Look again", scheduledBy: "assignee", ...limits } },
        }).where(eq(issues.id, id)),
      // What a change to A from the run on B leaves behind (adoptUnownedCheckoutRun).
      hold: (id: string) => db.update(issues).set({ executionRunId: runId, checkoutRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, id)),
      ring: () => heartbeat.tickIssueMonitors(new Date()),
      wakes: (id: string) => db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`),
      runsOf: (id: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${id}`)),
      runOnB: async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!,
      async end(outcome: { status: "succeeded" | "failed"; phase: "committed" | "terminal_failure" | "observed" } = { status: "succeeded", phase: "committed" }) {
        await db.update(heartbeatRuns).set({ status: outcome.status, startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        await db.update(nativeRunFinalizations).set({ phase: outcome.phase, leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
      },
      sweep: (issueId: string) => heartbeat.sweepStaleIssueLocks({ companyId, issueId }),
      async comment(id: string) {
        const [row] = await db.insert(issueComments).values({ companyId, issueId: id, body: "One thing more.", authorUserId: userId }).returning();
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: { issueId: id, commentId: row!.id },
          contextSnapshot: { issueId: id, wakeReason: "issue_commented", source: "issue.comment", wakeCommentId: row!.id, commentId: row!.id },
          requestedByActorType: "user", requestedByActorId: userId });
      },
    };
  }

  it("keeps its hour while the run is at work, then starts its own run once", async () => {
    const f = await seed();
    await f.setCheck(f.a); await f.hold(f.a);
    try {
      expect(await f.ring()).toMatchObject({ triggered: 0 });
      expect(await f.task(f.a)).toMatchObject({ monitorNextCheckAt: f.due, monitorLastTriggeredAt: null, monitorWakeRequestedAt: null });
      expect(await f.wakes(f.a)).toEqual([]);
      expect((await f.runOnB()).contextSnapshot).toEqual({ issueId: f.b, taskId: f.b });
      expect(await f.heartbeat.nextIssueMonitorAt()).toBeNull();

      await f.end();
      expect((await f.sweep(f.a)).cleared).toBe(1);
      expect(await f.heartbeat.nextIssueMonitorAt()).toBe(f.due.getTime());
      const ticks = await Promise.all([f.ring(), f.ring()]);
      expect(ticks.map(tick => tick.triggered).sort()).toEqual([0, 1]);
      expect(await f.ring()).toMatchObject({ triggered: 0 });
      expect(await f.runsOf(f.a)).toHaveLength(1);
      expect((await f.wakes(f.a)).map(wake => wake.reason)).toEqual(["issue_monitor_due"]);
      expect((await f.task(f.a)).monitorNextCheckAt).toBeNull();
    } finally { await f.heartbeat.drainActiveRunExecutions(); }
  });

  it("leaves a person's message on the other task with that task's run", async () => {
    const f = await seed();
    await f.setCheck(f.a); await f.hold(f.a);
    try {
      await f.ring();
      await f.comment(f.b);
      expect((await f.wakes(f.b)).map(wake => wake.status)).toEqual(["deferred_issue_execution"]);
      await f.end();
      // Simulate recovery after the process ended before draining B's saved comment.
      // The receipt resumer uses heartbeat's own wake queue, including all release callbacks.
      expect((await f.sweep(f.b)).cleared).toBe(1);
      const [saved] = await f.wakes(f.b);
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: saved!.companyId, requestId: saved!.id });
      expect((await f.task(f.a)).executionRunId).toBeNull();
      expect(await f.runsOf(f.b)).toHaveLength(1);
    } finally { await f.heartbeat.drainActiveRunExecutions(); }
  });

  for (const recoveryPolicy of ["escalate_to_board", "create_recovery_issue"] as const) {
    it.each(["deadline", "attempts"])("still acts at the %s limit: " + recoveryPolicy, async limit => {
      const f = await seed();
      const timeout = new Date(Date.now() + 60_000);
      const at = limit === "deadline" ? timeout : f.due;
      await f.setCheck(f.a, { recoveryPolicy, timeoutAt: timeout.toISOString(), maxAttempts: 1 }, limit === "attempts" ? 1 : 0);
      await f.hold(f.a);
      try {
        if (limit === "deadline") {
          expect(await f.ring()).toMatchObject({ checked: 0 });
          expect((await f.task(f.a)).monitorNextCheckAt).toEqual(f.due);
        }
        expect(await f.heartbeat.nextIssueMonitorAt()).toBe(at.getTime());
        await f.heartbeat.tickIssueMonitors(at);
        await f.heartbeat.tickIssueMonitors(at);
        expect(await f.task(f.a)).toMatchObject({ monitorNextCheckAt: null, executionRunId: f.runId });
        if (recoveryPolicy === "escalate_to_board") {
          expect(await f.db.select().from(issueComments).where(eq(issueComments.issueId, f.a))).toHaveLength(1);
        } else {
          expect(await f.db.select().from(issues).where(eq(issues.parentId, f.a))).toHaveLength(1);
        }
        expect(await f.wakes(f.a)).toEqual([]);
        expect(await f.runsOf(f.a)).toEqual([]);
        expect((await f.runOnB()).contextSnapshot).toEqual({ issueId: f.b, taskId: f.b });
      } finally { await f.heartbeat.drainActiveRunExecutions(); }
    });
  }

  async function withIdleMonitor(f: Awaited<ReturnType<typeof seed>>,
    act: (worker: ReturnType<typeof registerDeadlineWork>) => Promise<void>) {
    const errors: unknown[] = [];
    const delivery = createDeliveryWorkCoordinator({ owner: f.db, canRun: () => true, onError: error => errors.push(error) });
    try {
      // Register only the server's monitor worker. No routine or agent timer can wake it.
      const monitors = registerDeadlineWork(delivery, DELIVERY_QUEUES.issueMonitors, {
        retryMs: 50, notificationCoalesceMs: 50, canRun: () => true,
        run: signal => f.heartbeat.tickIssueMonitors(new Date(), () => !signal.aborted),
        next: f.heartbeat.nextIssueMonitorAt,
      });
      await monitors.ready;
      expect(monitors.reconciliationSnapshot().reconciled).toBe(true);
      expect(delivery.nextWakeAt()).toBeNull();
      expect(await f.wakes(f.a)).toEqual([]);
      await act(monitors);
      expect(errors).toEqual([]);
    } finally {
      await delivery.stop();
      await f.heartbeat.drainActiveRunExecutions();
    }
  }

  it.each(["stale-lock sweep", "terminal execution", "terminal checkout"])(
    "wakes an idle monitor queue when %s frees the only overdue task", async path => {
      const f = await seed();
      await f.setCheck(f.a);
      await f.hold(f.a);
      await f.end({ status: "failed", phase: "observed" });
      await withIdleMonitor(f, async () => {
        if (path === "stale-lock sweep") expect((await f.sweep(f.a)).cleared).toBe(1);
        else if (path === "terminal execution") expect(await issueService(f.db).clearExecutionRunIfTerminal(f.a)).toBe(true);
        else expect(await issueService(f.db).clearCheckoutRunIfTerminal(f.a)).toBe(true);
        await waitForCondition("the monitor worker to consume the overdue check",
          async () => (await f.task(f.a)).monitorNextCheckAt === null, 5_000);
        expect((await f.wakes(f.a)).map(wake => wake.reason)).toEqual(["issue_monitor_due"]);
        expect(await f.runsOf(f.a)).toHaveLength(1);
      });
    }, 15_000);

  it.each(["unarchive", "open visibility", "move the task"])(
    "rearms an idle recovery deadline when the project no longer blocks it: %s", async change => {
      const f = await seed();
      const { agentId, companyId } = fixture.current;
      const previous = process.env.PAPERCLIP_HIDDEN_SETTINGS;
      try {
        process.env.PAPERCLIP_HIDDEN_SETTINGS = "tasks.privacy";
        const projectId = randomUUID();
        await f.db.insert(projects).values({ id: projectId, companyId, name: "Archived " + projectId,
          visibility: "private", archivedAt: new Date() });
        await f.db.update(issues).set({ projectId }).where(eq(issues.id, f.a));
        await issueService(f.db).assertCheckoutOwner(f.a, agentId, f.runId);
        expect((await f.task(f.a)).executionRunId).toBe(f.runId);
        const timeout = new Date(Date.now() + 2_000);
        await f.setCheck(f.a, { recoveryPolicy: "create_recovery_issue", timeoutAt: timeout.toISOString() });
        await withIdleMonitor(f, async () => {
          if (change === "move the task") await issueService(f.db).update(f.a, { projectId: null });
          else await projectService(f.db).update(projectId, change === "unarchive" ? { archivedAt: null } : { visibility: "open" });
          expect(Date.now()).toBeLessThan(timeout.getTime());
          const children = () => f.db.select().from(issues).where(eq(issues.parentId, f.a));
          await waitForCondition("the monitor worker to create the recovery task", async () => (await children()).length > 0, 8_000);
          expect(await children()).toHaveLength(1);
          expect(await f.task(f.a)).toMatchObject({ monitorNextCheckAt: null, executionRunId: f.runId });
          expect(await f.wakes(f.a)).toEqual([]);
        });
      } finally {
        if (previous === undefined) delete process.env.PAPERCLIP_HIDDEN_SETTINGS;
        else process.env.PAPERCLIP_HIDDEN_SETTINGS = previous;
      }
    }, 20_000);

  it.each(["archive", "replace"])("keeps the right check when a change wins during recovery: %s", async change => {
    const f = await seed();
    const { companyId, agentId } = fixture.current;
    const previous = process.env.PAPERCLIP_HIDDEN_SETTINGS;
    const projectId = randomUUID(), other = randomUUID();
    const projectsSvc = projectService(f.db);
    const children = () => f.db.select().from(issues).where(eq(issues.parentId, f.a));
    const replacement = new Date(Date.now() + 120_000);
    try {
      process.env.PAPERCLIP_HIDDEN_SETTINGS = "tasks.privacy";
      await f.db.insert(projects).values([projectId, other].map(id => ({
        id, companyId, name: id, visibility: "private", archivedAt: new Date(),
      })));
      await f.db.update(issues).set({ projectId }).where(eq(issues.id, f.a));
      await issueService(f.db).assertCheckoutOwner(f.a, agentId, f.runId);
      await f.setCheck(f.a, { recoveryPolicy: "create_recovery_issue", timeoutAt: f.due.toISOString() });

      await withIdleMonitor(f, async worker => {
        await f.db.transaction(async tx => {
          // A visibility edit on another project holds the company's privacy
          // lock. Reopening this one starts the worker but not the child yet.
          await projectService(tx as unknown as Db).update(other, { visibility: "open" });
          const [owner] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
          await projectsSvc.update(projectId, { archivedAt: null });
          await waitForCondition("child creation waiting for the privacy lock", async () => {
            const waiting = await f.db.execute(sql`select 1 from pg_locks
              where locktype = 'advisory' and not granted and ${owner!.pid}::int = any(pg_blocking_pids(pid))`);
            return waiting.length > 0;
          });
          if (change === "archive") await projectsSvc.update(projectId, { archivedAt: new Date() });
          else await f.setCheck(f.a, {}, 0, replacement);
        });
        await waitForCondition("the monitor worker to reconcile", () => worker.reconciliationSnapshot().reconciled);
        expect(await f.task(f.a)).toMatchObject({
          monitorNextCheckAt: change === "archive" ? f.due : replacement,
          monitorWakeRequestedAt: null, executionRunId: f.runId,
        });
        expect(await children()).toHaveLength(0);
        expect(await f.wakes(f.a)).toEqual([]);
        if (change === "archive") {
          await projectsSvc.update(projectId, { archivedAt: null });
          await waitForCondition("recovery after reopening", async () => (await children()).length > 0);
          expect((await f.task(f.a)).monitorNextCheckAt).toBeNull();
        }
      });
      const created = await children();
      expect(created).toHaveLength(change === "archive" ? 1 : 0);
      if (created.length) {
        expect((await f.wakes(created[0]!.id)).filter(wake => wake.reason === "issue_monitor_recovery_issue")).toHaveLength(1);
      }
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_HIDDEN_SETTINGS;
      else process.env.PAPERCLIP_HIDDEN_SETTINGS = previous;
    }
  }, 45_000);

  it("does not merge a check into a running unscoped heartbeat", async () => {
    const f = await seed();
    const { companyId } = fixture.current;
    const agentId = randomUUID();
    const dir = await mkdtemp(join(tmpdir(), "monitor-process-"));
    const release = () => writeFile(join(dir, "release"), "done");
    try {
      // Keep the real process adapter alive until the test lets the heartbeat finish.
      await writeFile(join(dir, "hold.mjs"), `
        import { existsSync, watch, writeFileSync } from "node:fs";
        const done = () => { if (existsSync("release")) watcher.close(); };
        const watcher = watch(".", done);
        writeFileSync("started", process.env.PAPERCLIP_RUN_ID);
        done();
      `);
      await f.db.update(companies).set({ defaultResponsibleUserId: f.userId }).where(eq(companies.id, companyId));
      await f.db.insert(agents).values({ id: agentId, companyId, name: "Process", role: "engineer", status: "idle",
        adapterType: "process", adapterConfig: { command: process.execPath, args: [join(dir, "hold.mjs")], cwd: dir, timeoutSec: 30 },
        lastHeartbeatAt: new Date(Date.now() - 120_000), runtimeConfig: { heartbeat: { enabled: true, intervalSec: 60 } } });
      await f.db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, f.a));
      await f.setCheck(f.a);
      expect(await f.heartbeat.tickAgentTimers()).toMatchObject({ enqueued: 1 });
      await waitForCondition("the unscoped process to start", () => existsSync(join(dir, "started")));
      const [holder] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
      expect(holder).toMatchObject({ status: "running", contextSnapshot: { wakeReason: "heartbeat_timer" } });
      expect(boundRunIssueId(holder!)).toBeNull();
      await issueService(f.db).assertCheckoutOwner(f.a, agentId, holder!.id);
      expect(await f.ring()).toMatchObject({ checked: 0, triggered: 0 });
      expect(await f.task(f.a)).toMatchObject({ executionRunId: holder!.id, monitorNextCheckAt: f.due });
      expect(await f.heartbeat.nextIssueMonitorAt()).toBeNull();
      expect(await f.wakes(f.a)).toEqual([]);
      await release();
      await f.heartbeat.drainActiveRunExecutions();
      const [ended] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, holder!.id));
      expect(ended!.status).toBe("succeeded");
      expect(boundRunIssueId(ended!)).toBeNull();
      expect(await f.ring()).toMatchObject({ triggered: 1 });
      expect(await f.ring()).toMatchObject({ triggered: 0 });
      const due = (await f.wakes(f.a)).filter(wake => wake.reason === "issue_monitor_due");
      expect(due).toHaveLength(1);
      expect(due[0]!.runId).not.toBe(holder!.id);
      expect((await f.runsOf(f.a)).map(run => run.id)).toContain(due[0]!.runId);
      expect((await f.task(f.a)).monitorNextCheckAt).toBeNull();
    } finally {
      await release();
      await f.heartbeat.drainActiveRunExecutions();
      await rm(dir, { recursive: true, force: true });
    }
  }, 45_000);

  it.each(["running", "failed but unsettled"])("keeps its hour when a %s holder appears at claim", async state => {
    const f = await seed();
    await f.setCheck(f.a);
    if (state === "failed but unsettled") await f.end({ status: "failed", phase: "observed" });
    // The other run's change commits between the scheduler's claim and admission.
    await f.db.execute(sql.raw(`create function take_after_claim() returns trigger language plpgsql as $$ begin
      if old.monitor_wake_requested_at is null and new.monitor_wake_requested_at is not null then new.execution_run_id := '${f.runId}'; end if; return new; end $$`));
    await f.db.execute(sql.raw(`create trigger take_after_claim before update on issues for each row when (old.id = '${f.a}') execute function take_after_claim()`));
    try {
      expect(await f.ring()).toMatchObject({ triggered: 0, skipped: 1 });
      expect(await f.task(f.a)).toMatchObject({ executionRunId: f.runId, monitorNextCheckAt: f.due, monitorLastTriggeredAt: null, monitorWakeRequestedAt: null });
      expect(await f.wakes(f.a)).toEqual([]);
      expect((await f.runOnB()).contextSnapshot).toEqual({ issueId: f.b, taskId: f.b });
    } finally {
      await f.db.execute(sql.raw("drop trigger take_after_claim on issues")); await f.db.execute(sql.raw("drop function take_after_claim()"));
      await f.heartbeat.drainActiveRunExecutions();
    }
  });

  it("keeps a recovery deadline parked when a closed project makes it an owner wake", async () => {
    const f = await seed();
    const previous = process.env.PAPERCLIP_HIDDEN_SETTINGS;
    try {
      process.env.PAPERCLIP_HIDDEN_SETTINGS = "tasks.privacy";
      const projectId = randomUUID();
      await f.db.insert(projects).values({ id: projectId, companyId: fixture.current.companyId,
        name: "Closed", visibility: "private", archivedAt: new Date() });
      await f.db.update(issues).set({ projectId }).where(eq(issues.id, f.a));
      await f.hold(f.a);
      await f.setCheck(f.a, { recoveryPolicy: "create_recovery_issue", timeoutAt: f.due.toISOString() });
      expect(await f.heartbeat.nextIssueMonitorAt()).toBeNull();
      expect(await f.ring()).toMatchObject({ checked: 0 });
      expect((await f.task(f.a)).monitorNextCheckAt).toEqual(f.due);
      await f.end();
      expect(await f.heartbeat.nextIssueMonitorAt()).toBe(f.due.getTime());
      await f.ring();
      expect((await f.wakes(f.a)).map(wake => wake.reason)).toEqual(["issue_monitor_recovery"]);
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_HIDDEN_SETTINGS;
      else process.env.PAPERCLIP_HIDDEN_SETTINGS = previous;
      await f.heartbeat.drainActiveRunExecutions();
    }
  });

  it("holds owner recovery too, but not after a final no-result replacement denial", async () => {
    const f = await seed();
    await f.setCheck(f.a, { recoveryPolicy: "wake_owner", maxAttempts: 1 }, 1);
    await f.hold(f.a);
    try {
      await f.end({ status: "failed", phase: "observed" });
      expect(await f.heartbeat.nextIssueMonitorAt()).toBeNull();
      expect(await f.ring()).toMatchObject({ checked: 0 });
      await f.db.update(nativeRunFinalizations).set({ failureDetail: { replacementDenied: "superseded" } })
        .where(eq(nativeRunFinalizations.runId, f.runId));
      expect(await f.heartbeat.nextIssueMonitorAt()).toBe(f.due.getTime());
      await f.ring();
      expect((await f.wakes(f.a)).map(wake => wake.reason)).toEqual(["issue_monitor_recovery"]);
      expect(await f.runsOf(f.a)).toHaveLength(1);
    } finally { await f.heartbeat.drainActiveRunExecutions(); }
  });

  it("starts although the ended run never let go of the task", async () => {
    const f = await seed();
    await f.setCheck(f.a); await f.hold(f.a);
    try {
      await f.end({ status: "failed", phase: "terminal_failure" });
      expect((await f.task(f.a)).executionRunId).toBe(f.runId);
      expect(await f.ring()).toMatchObject({ triggered: 1 });
      expect(await f.runsOf(f.a)).toHaveLength(1);
    } finally { await f.heartbeat.drainActiveRunExecutions(); }
  });

  it("refuses a person's check now and keeps the hour, as for a run on the task itself", async () => {
    const f = await seed();
    await f.setCheck(f.a); await f.setCheck(f.b); await f.hold(f.a);
    try {
      expect(await f.ring()).toMatchObject({ checked: 0 });
      for (const id of [f.a, f.b]) {
        await expect(f.heartbeat.triggerIssueMonitor(id, { actorType: "user", actorId: "person" })).rejects.toMatchObject({ status: 409 });
        expect(await f.task(id)).toMatchObject({ monitorNextCheckAt: f.due, monitorLastTriggeredAt: null });
      }
    } finally { await f.heartbeat.drainActiveRunExecutions(); }
  });
});
