// Fork-only integration cover: a Postgres deadlock victim on the execution-start
// agent status write or on a run-start issue-lock transaction is retried, while
// non-transient failures and an exhausted retry limit still surface. Real
// embedded PostgreSQL only.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  environmentLeases,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { NATIVE_STARTUP_CLEANUP_PENDING, requestNativeStartupCleanup } from "../services/native-runtime/native-startup-cleanup.js";
import { postgresErrorCode } from "../services/transient-lock-contention.js";
import { reconcileAbandonedExecutionControl } from "../services/execution-control-reconciliation.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } from "../services/execution-control-deadline.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

async function waitFor(description: string, condition: () => Promise<boolean>, timeoutMs = 15_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await condition()) return;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  throw new Error(`Timed out waiting for ${description}`);
}

describeEmbeddedPostgres("run-start and delivery deadlock retry (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("run-delivery-deadlock-retry-");
    db = createDb(temporary.connectionString, { maxConnections: 8 });
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function seedCompanyAndAgent(adapterType = "process") {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companies).values({ id: companyId, name: "Deadlock retry", issuePrefix: `DR${companyId.slice(0, 6).toUpperCase()}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle",
      lifecycleState: "ready", adapterType, adapterConfig: adapterType === "process"
        ? { command: process.execPath, args: ["-e", "console.log('run started')"], cwd: process.cwd() }
        : { provider: "codex" }, runtimeConfig: {}, permissions: {} });
    return { companyId, agentId };
  }

  async function waitForBlockedLock(holderPid: () => number | undefined) {
    await waitFor("a lock waiter blocked by the competitor transaction", async () => {
      const pid = holderPid();
      if (pid === undefined) return false;
      const rows = await db.execute<{ value: number }>(sql`
        select count(*)::int as value from pg_locks
        where not granted and ${pid} = any(pg_blocking_pids(pid))`);
      return Number(rows[0]?.value ?? 0) > 0;
    });
  }

  async function firstBlockedPid(holderPid: () => number | undefined): Promise<number> {
    let found: number | undefined;
    await waitFor("a lock waiter blocked by the held row", async () => {
      const pid = holderPid();
      if (pid === undefined) return false;
      const rows = await db.execute<{ pid: number }>(sql`
        select pid::int as pid from pg_locks
        where not granted and ${pid} = any(pg_blocking_pids(pid)) limit 1`);
      found = rows[0]?.pid === undefined ? undefined : Number(rows[0].pid);
      return found !== undefined;
    });
    return found!;
  }

  it("retries the execution-start agent status write after a deadlock and starts the run", async () => {
    const { companyId, agentId } = await seedCompanyAndAgent();
    const targetIssueId = randomUUID();
    const gateIssueId = randomUUID();
    const seedId = randomUUID();
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0 } } })
      .where(eq(agents.id, agentId));
    await db.insert(issues).values([
      { id: targetIssueId, companyId, title: "Deadlock resource", status: "todo", priority: "medium" },
      { id: gateIssueId, companyId, title: "Deadlock gate", status: "todo", priority: "medium" },
    ]);
    const suffix = seedId.replaceAll("-", "").slice(0, 12);
    const sequence = `fork_agent_start_${suffix}`;
    const fn = `fork_agent_start_fn_${suffix}`;
    const trigger = `fork_agent_start_trigger_${suffix}`;
    await db.execute(sql.raw(`
      create sequence ${sequence};
      create function ${fn}() returns trigger language plpgsql as $f$
      begin
        if new.id = '${agentId}'::uuid and new.status = 'running' and old.status <> 'running' then
          perform nextval('${sequence}');
          perform 1 from issues where id = '${gateIssueId}'::uuid for update;
          perform 1 from issues where id = '${targetIssueId}'::uuid for key share;
        end if;
        return new;
      end $f$;
      create trigger ${trigger} after update of status on agents
        for each row execute function ${fn}();`));
    let releaseGate!: () => void;
    const allowGateRelease = new Promise<void>(resolve => { releaseGate = resolve; });
    let gateLocked!: () => void;
    const gateLock = new Promise<void>(resolve => { gateLocked = resolve; });
    let gatePid: number | undefined;
    let competitor: Promise<unknown> | undefined;
    let gate: Promise<unknown> | undefined;
    try {
      // Hold the gate issue row so the execution-start write stops after taking
      // the agent row and before touching the issue row the competitor will hold.
      gate = db.transaction(async tx => {
        const pidRows = await tx.execute<{ pid: number }>(sql`select pg_backend_pid()::int as pid`);
        gatePid = Number(pidRows[0]?.pid);
        await tx.execute(sql`set local deadlock_timeout = '30s'`);
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, gateIssueId)).for("update");
        gateLocked();
        await allowGateRelease;
      });
      await gateLock;

      const heartbeat = heartbeatService(db);
      const execution = heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual" });
      const executionPid = await firstBlockedPid(() => gatePid);

      competitor = db.transaction(async tx => {
        await tx.execute(sql`set local deadlock_timeout = '30s'`);
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, targetIssueId)).for("update");
        await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, agentId)).for("update");
      });
      await waitForBlockedLock(() => executionPid);
      releaseGate();
      await gate;

      const [executionResult] = await Promise.allSettled([execution]);
      expect(executionResult.status).toBe("fulfilled");
      await heartbeat.drainActiveRunExecutions();
      const competitorResult = await Promise.allSettled([competitor]);
      expect(competitorResult[0]?.status, "the competitor transaction should be the surviving side").toBe("fulfilled");

      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
      const attempts = await db.execute<{ value: string }>(sql.raw(`select last_value::text as value from ${sequence}`));
      const primary = runs.find(run => run.invocationSource === "on_demand");
      expect({ attempts: Number(attempts[0]?.value), status: primary?.status, errorCode: primary?.errorCode ?? null })
        .toEqual({ attempts: 2, status: "succeeded", errorCode: null });
      const [agent] = await db.select({ status: agents.status }).from(agents).where(eq(agents.id, agentId));
      expect(agent?.status).not.toBe("running");
    } finally {
      releaseGate();
      await Promise.allSettled([gate, competitor].filter(Boolean));
      await db.execute(sql.raw(`drop trigger if exists ${trigger} on agents; drop function if exists ${fn}(); drop sequence if exists ${sequence};`));
    }
  }, 120_000);

  async function seedNativeStartupCleanup() {
    const { companyId, agentId } = await seedCompanyAndAgent("paperclip_runner");
    const issueId = randomUUID();
    const runId = randomUUID();
    const leaseOwner = `controller-${randomUUID()}`;
    const leaseId = randomUUID();
    const contextId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Native startup", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      scopeKind: "issue", issueId, nativeIssueId: issueId, invocationSource: "on_demand", triggerDetail: "system",
      contextSnapshot: { issueId }, runnerProfileJson: {} });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", attempt: 1,
      leaseOwner, controllerGeneration: 1, leaseExpiresAt: new Date(Date.now() + 60_000) });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      provider: "plugin", providerLeaseId: `task-${runId}`, status: "active", metadata: { runnerTaskLease: true } });
    return { companyId, agentId, issueId, runId, leaseOwner, leaseId, contextId };
  }

  it("retries a deadlocked run-start issue-lock cleanup transaction and commits it once", async () => {
    const seeded = await seedNativeStartupCleanup();
    let releaseGate!: () => void;
    const allowGateRelease = new Promise<void>(resolve => { releaseGate = resolve; });
    let gateLocked!: () => void;
    const gateLock = new Promise<void>(resolve => { gateLocked = resolve; });
    let releaseCompetitorIssue!: () => void;
    const allowCompetitorIssue = new Promise<void>(resolve => { releaseCompetitorIssue = resolve; });
    let runLocked!: () => void;
    const runLock = new Promise<void>(resolve => { runLocked = resolve; });
    let gatePid: number | undefined;
    let competitor: Promise<unknown> | undefined;
    let outcomePromise: Promise<{ ok: true; value: boolean } | { ok: false; error: unknown }> | undefined;
    let gate: Promise<unknown> | undefined;
    try {
      // Hold the coordinator row so the cleanup transaction takes the issue row
      // and stops before the heartbeat run row.
      gate = db.transaction(async tx => {
        const pidRows = await tx.execute<{ pid: number }>(sql`select pg_backend_pid()::int as pid`);
        gatePid = Number(pidRows[0]?.pid);
        await tx.execute(sql`set local deadlock_timeout = '30s'`);
        await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
          .where(eq(nativeRunFinalizations.runId, seeded.runId)).for("update");
        gateLocked();
        await allowGateRelease;
      });
      await gateLock;
      outcomePromise = requestNativeStartupCleanup(db, {
        companyId: seeded.companyId, agentId: seeded.agentId, runId: seeded.runId,
        contextId: seeded.contextId, deadlineAtMs: Date.now() - 1_000, leaseOwner: seeded.leaseOwner,
        requiresPreparationStop: false, leaseId: seeded.leaseId,
      }).then(value => ({ ok: true as const, value }), (error: unknown) => ({ ok: false as const, error }));
      const cleanupPid = await firstBlockedPid(() => gatePid);

      competitor = db.transaction(async tx => {
        await tx.execute(sql`set local deadlock_timeout = '30s'`);
        await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId)).for("update");
        runLocked();
        await allowCompetitorIssue;
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, seeded.issueId)).for("update");
      });
      await runLock;
      releaseCompetitorIssue();
      await waitForBlockedLock(() => cleanupPid);
      releaseGate();
      await gate;

      const [cleanupResult] = await Promise.allSettled([outcomePromise]);
      const outcome = cleanupResult.status === "fulfilled" ? cleanupResult.value : { ok: false as const, error: cleanupResult.reason };
      const competitorResult = await Promise.allSettled([competitor]);
      expect(competitorResult[0]?.status, "the competitor transaction should be the surviving side").toBe("fulfilled");

      expect(outcome.ok, outcome.ok ? undefined : `failed with ${postgresErrorCode(outcome.error) ?? "no SQLSTATE"}: ${String(outcome.error)}`).toBe(true);
      expect(outcome.ok && outcome.value).toBe(true);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, seeded.runId));
      expect(run).toMatchObject({ errorCode: NATIVE_STARTUP_CLEANUP_PENDING,
        resultJson: { nativeStartupCleanup: { contextId: seeded.contextId, state: "pending" } } });
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, seeded.runId));
      expect(coordinator).toMatchObject({ phase: "terminal_failure", failureCode: NATIVE_STARTUP_CLEANUP_PENDING });
      const activities = await db.select({ id: activityLog.id }).from(activityLog).where(and(
        eq(activityLog.companyId, seeded.companyId), eq(activityLog.runId, seeded.runId),
        eq(activityLog.action, "native.startup_cleanup_requested")));
      expect(activities).toHaveLength(1);
    } finally {
      releaseGate();
      releaseCompetitorIssue();
      await Promise.allSettled([gate, competitor, outcomePromise].filter(Boolean));
    }
  }, 120_000);

  async function withRunUpdateTrigger(runId: string, errorCode: string, label: string) {
    const suffix = `${label}_${runId.replaceAll("-", "").slice(0, 10)}`;
    const sequence = `fork_${suffix}_attempts`;
    const fn = `fork_${suffix}_fn`;
    const trigger = `fork_${suffix}_trigger`;
    await db.execute(sql.raw(`
      create sequence ${sequence};
      create function ${fn}() returns trigger language plpgsql as $f$
      begin
        perform nextval('${sequence}');
        raise exception 'fork ${label} failure' using errcode = '${errorCode}';
      end $f$;
      create trigger ${trigger} before update on heartbeat_runs
        for each row when (old.id = '${runId}'::uuid) execute function ${fn}();`));
    return {
      async attempts() {
        const rows = await db.execute<{ value: string }>(sql.raw(`select last_value::text as value from ${sequence}`));
        return Number(rows[0]?.value ?? 0);
      },
      async drop() {
        await db.execute(sql.raw(`drop trigger if exists ${trigger} on heartbeat_runs; drop function if exists ${fn}(); drop sequence if exists ${sequence};`));
      },
    };
  }

  it("does not retry a non-transient failure on a wrapped transaction", async () => {
    const seeded = await seedNativeStartupCleanup();
    const fault = await withRunUpdateTrigger(seeded.runId, "23514", "deterministic");
    try {
      const outcome = await requestNativeStartupCleanup(db, {
        companyId: seeded.companyId, agentId: seeded.agentId, runId: seeded.runId,
        contextId: seeded.contextId, deadlineAtMs: Date.now() - 1_000, leaseOwner: seeded.leaseOwner,
        requiresPreparationStop: false, leaseId: seeded.leaseId,
      }).then(value => ({ ok: true as const, value }), (error: unknown) => ({ ok: false as const, error }));
      expect(outcome.ok).toBe(false);
      if (!outcome.ok) expect(postgresErrorCode(outcome.error)).toBe("23514");
      expect(await fault.attempts()).toBe(1);
    } finally {
      await fault.drop();
    }
  }, 60_000);

  it("bounds retries when every attempt is a deadlock victim", async () => {
    const seeded = await seedNativeStartupCleanup();
    const fault = await withRunUpdateTrigger(seeded.runId, "40P01", "deadlock");
    try {
      const outcome = await requestNativeStartupCleanup(db, {
        companyId: seeded.companyId, agentId: seeded.agentId, runId: seeded.runId,
        contextId: seeded.contextId, deadlineAtMs: Date.now() - 1_000, leaseOwner: seeded.leaseOwner,
        requiresPreparationStop: false, leaseId: seeded.leaseId,
      }).then(value => ({ ok: true as const, value }), (error: unknown) => ({ ok: false as const, error }));
      expect(outcome.ok).toBe(false);
      if (!outcome.ok) expect(postgresErrorCode(outcome.error)).toBe("40P01");
      expect(await fault.attempts()).toBe(5);
    } finally {
      await fault.drop();
    }
  }, 60_000);

  async function seedReconciliationCandidate(deadline: Date) {
    const { companyId, agentId } = await seedCompanyAndAgent("paperclip_runner");
    const issueId = randomUUID();
    const runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Reconciliation lock", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      scopeKind: "issue", issueId, nativeIssueId: issueId, invocationSource: "on_demand", triggerDetail: "system",
      contextSnapshot: { issueId }, runnerProfileJson: {}, executionControlDeadlineAt: deadline });
    return { companyId, agentId, issueId, runId };
  }

  it("gives up on a lock-timed-out reconciliation candidate after one lock timeout and still reconciles the next", async () => {
    const now = new Date();
    const locked = await seedReconciliationCandidate(new Date(now.getTime() - 20_000));
    const next = await seedReconciliationCandidate(new Date(now.getTime() - 10_000));
    let releaseHolder!: () => void;
    const release = new Promise<void>(resolve => { releaseHolder = resolve; });
    let holderLocked!: () => void;
    const lockedAcquired = new Promise<void>(resolve => { holderLocked = resolve; });
    // Hold the first candidate's issue row FOR UPDATE. The promise resolves only
    // after Postgres has granted the lock, so no fixed sleep is needed.
    const holder = db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, locked.issueId)).for("update");
      holderLocked();
      await release;
    });
    await lockedAcquired;
    let elapsedMs = 0;
    try {
      const startedAt = performance.now();
      const result = await reconcileAbandonedExecutionControl(db, now);
      elapsedMs = performance.now() - startedAt;
      console.log(`reconciliation with one held issue row took ${Math.round(elapsedMs)} ms`);
      expect(elapsedMs).toBeLessThan(2_500);
      expect(result.surfaced).toBe(1);
      const [lockedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, locked.runId));
      expect(lockedRun?.status).toBe("running");
      expect(lockedRun?.executionControlDeadlineAt).not.toBeNull();
      const [nextRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next.runId));
      expect(nextRun?.status).toBe("failed");
      expect(nextRun?.errorCode).toBe(EXECUTION_FINALIZATION_DEADLINE_EXCEEDED);
      expect(nextRun?.executionControlDeadlineAt).toBeNull();
    } finally {
      releaseHolder();
      await holder;
      await db.update(heartbeatRuns).set({ executionControlDeadlineAt: null })
        .where(eq(heartbeatRuns.id, locked.runId));
    }
  }, 60_000);
});
