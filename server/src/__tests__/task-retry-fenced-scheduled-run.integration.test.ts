// Fork-only: a Retry that names a scheduled run after Stop has fenced it, before Stop settles it.
// Real server, real Postgres, real HTTP routes and a real local process agent; nothing mocked.
// Ordering is by PostgreSQL advisory locks only.
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { agents, authUsers, budgetPolicies, companyMemberships, costEvents, createDb, issues } from "@paperclipai/db";
import { beforeAll, describe, expect, it } from "vitest";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { flushBudgetEvaluationWork } from "../services/budgets.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { createMaintenanceArtifacts, maintenanceDatabaseSupport } from "./helpers/maintenance/environment.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

const externalDatabaseUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_MAINTENANCE_BOOT_TEST_DATABASE_URL");
const databaseSupport = await maintenanceDatabaseSupport(externalDatabaseUrl);
const describeDatabase = databaseSupport.supported ? describe : describe.skip;
if (!databaseSupport.supported) console.warn(`Skipping fenced scheduled-run Retry tests: ${databaseSupport.reason ?? "unsupported environment"}`);
const retryTest = it.extend<{ databaseUrl: string }>({
  databaseUrl: async ({}, use) => {
    const temporary = externalDatabaseUrl ? undefined : await startEmbeddedPostgresTestDatabase("fenced-retry-");
    const databaseUrl = externalDatabaseUrl ?? temporary!.connectionString;
    try {
      if (externalDatabaseUrl) {
        if (!new URL(databaseUrl).pathname.endsWith("_test")) throw new Error("Fenced Retry tests require an owned disposable _test database");
        const fixture = createDb(databaseUrl, { maxConnections: 1 });
        try {
          const tables = await fixture.$client<{ tablename: string }[]>`select tablename from pg_tables where schemaname='public'`;
          if (tables.length) await fixture.$client.unsafe(`truncate ${tables.map(table => `"${table.tablename.replaceAll('"', '""')}"`).join(",")} cascade`);
        } finally { await fixture.$client.end(); }
      }
      await use(databaseUrl);
    } finally { await temporary?.cleanup(); }
  },
});

async function until(label: string, check: () => Promise<boolean>) {
  const deadline = Date.now() + 45_000;
  while (!await check()) {
    if (Date.now() >= deadline) throw new Error(`Did not observe ${label}`);
    await delay(25);
  }
}

describeDatabase("Retry on a scheduled run that Stop has fenced", () => {
  beforeAll(async () => {
    await prepareMaintenanceRuntime();
  }, 150_000);

  // A failed source run and its scheduled successor, which is not due during the test.
  async function scheduledRun(databaseUrl: string) {
    const files = await createMaintenanceArtifacts();
    const server = await startMaintenanceServer(databaseUrl);
    const db = createDb(databaseUrl, { maxConnections: 3 });
    const sql = db.$client;
    const dispose = async () => {
      // Closing the gate connection first also frees the server on assertion failure.
      try { await sql.end({ timeout: 1 }); } finally {
        try { await server.stop(); } finally { await files.dispose(); }
        if (externalDatabaseUrl) {
          const cleanup = createDb(databaseUrl, { maxConnections: 1 });
          try {
            await cleanup.$client.unsafe(`drop trigger if exists retry_expedite_gate on heartbeat_runs;
              drop trigger if exists retry_fence_gate on heartbeat_runs; drop trigger if exists retry_budget_gate on heartbeat_runs;
              drop function if exists held_retry_gate(); drop function if exists held_budget_gate()`);
          } finally { await cleanup.$client.end(); }
        }
      }
    };
    try {
      await server.settled(100);
      const company = await server.api<{ id: string }>("POST", "/companies", { name: "Fenced Retry" });
      const other = randomUUID();
      for (const id of ["local-board", other]) {
        await db.insert(authUsers).values({ id, name: "Operator", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
        await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: id, status: "active", membershipRole: "owner" }).onConflictDoNothing();
      }
      const board = await boardAuthService(db).createNamedBoardApiKey({ userId: other, name: "Retry operator" });
      // The first run exits 1; every later run prints the proof line.
      const script = `
        const fs = require('node:fs');
        const marker = ${JSON.stringify(files.directory + "/started")};
        if (!fs.existsSync(marker)) { fs.writeFileSync(marker, 'first'); process.exit(1); }
        else console.log('fenced-retry-proof');`;
      const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Process", adapterType: "process", status: "idle", lifecycleState: "ready",
        adapterConfig: { command: process.execPath, args: ["-e", script], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
      const [task] = await db.insert(issues).values({ companyId: company.id, title: "Task", status: "todo",
        assigneeAgentId: agent!.id, responsibleUserId: "local-board" }).returning();

      const gate = async (key: number) => {
        const lock = await sql.reserve();
        await lock`select pg_advisory_lock(${key})`;
        return async () => {
          await lock`select pg_advisory_unlock(${key})`;
          lock.release();
        };
      };
      const waiting = (key: number) => until(`waiter on ${key}`, async () => (await sql`select 1 from pg_locks
        where locktype='advisory' and objid=${key} and not granted`).length > 0);
      await sql.unsafe(`create function held_retry_gate() returns trigger language plpgsql as $$begin
        perform pg_advisory_xact_lock(tg_argv[0]::bigint); return new; end$$`);
      const runs = async () => sql`select h.id, h.status, h.retry_of_run_id, h.started_at,
        h.context_snapshot->>'taskRetryRequestId' as retry, h.responsible_user_id as actor, c.responsible_user_id as identity,
        c.status as identity_status, c.cause, h.stdout_excerpt
        from heartbeat_runs h left join run_identity_contexts c on h.active_identity_context_id=c.id where h.agent_id=${agent!.id} order by h.created_at`;
      const read = async (id: string) => (await sql`select id, status, error, run_id from agent_wakeup_requests where id=${id}`)[0];
      const click = async (observedRunId: string) => {
        const response = await fetch(`http://127.0.0.1:${server.port}/api/issues/${task!.id}/retry`, {
          method: "POST", signal: AbortSignal.timeout(30_000), headers: { "Content-Type": "application/json", Authorization: `Bearer ${board.token}` },
          body: JSON.stringify({ observedRunId, idempotencyKey: randomUUID() }),
        });
        return { status: response.status, receipt: await response.json() as { accepted: boolean; requestId: string | null; stale?: boolean } };
      };
      // A new click on the stopped run runs once, for the person who clicked.
      const runsOnce = async (scheduledId: string) => {
        const again = await click(scheduledId);
        expect(again.status, JSON.stringify(again.receipt)).toBe(202);
        expect(again.receipt.accepted).toBe(true);
        const id = again.receipt.requestId!;
        await until("Retry outcome", async () => ["cancelled", "skipped", "failed"].includes((await read(id))?.status) ||
          (await runs()).some(row => row.retry === id && ["succeeded", "failed", "cancelled"].includes(row.status)));
        const rows = await runs();
        const receipt = await read(id);
        expect(receipt).toMatchObject({ status: "coalesced", run_id: expect.any(String) });
        expect(rows.filter(row => row.retry === id)).toMatchObject([{ id: receipt!.run_id, status: "succeeded", actor: other, identity: other,
          identity_status: "accepted", cause: "task_retry", stdout_excerpt: expect.stringContaining("fenced-retry-proof") }]);
        expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
      };

      const source = await server.api<{ id: string }>("POST", `/agents/${agent!.id}/heartbeat/invoke`, { payload: { issueId: task!.id } });
      await until("source completion", async () => (await sql`select 1 from heartbeat_runs h, agents a, issues i
        where h.id=${source.id} and h.status='failed' and a.id=${agent!.id} and a.status <> 'running'
          and i.id=${task!.id} and i.execution_run_id is distinct from ${source.id}::uuid`).length > 0);
      // The server's own bounded backoff schedules the successor. It is not due during the test.
      const backoff = await heartbeatService(db).scheduleBoundedRetry(source.id, { delayMs: 3_600_000 });
      expect(backoff).toMatchObject({ outcome: "scheduled", run: { status: "scheduled_retry", retryOfRunId: source.id } });
      const scheduledId = (backoff as { run: { id: string } }).run.id;
      return { server, sql, gate, waiting, runs, read, click, runsOnce, scheduledId, dispose, companyId: company.id, agentId: agent!.id };
    } catch (error) {
      await dispose();
      throw error;
    }
  }

  retryTest("is answered as stale, saves nothing, and a new click after Stop runs once", async ({ databaseUrl }) => {
    const { server, sql, gate, waiting, runs, read, click, runsOnce, scheduledId, dispose } = await scheduledRun(databaseUrl);
    try {
      // Hold Stop's settlement, with the scheduled row locked, after its fence committed.
      await sql.unsafe(`create trigger retry_expedite_gate before update on heartbeat_runs
        for each row when (old.status='scheduled_retry' and new.status<>'scheduled_retry') execute function held_retry_gate('13680445')`);
      const settle = await gate(13680445);
      const stop = server.api<{ status: string }>("POST", `/heartbeat-runs/${scheduledId}/cancel`, {});
      await waiting(13680445);
      expect((await sql`select status, result_json ? 'startupCancellation' as fenced from heartbeat_runs where id=${scheduledId}`)[0])
        .toMatchObject({ status: "scheduled_retry", fenced: true });
      // The person saw the scheduled run itself. Admission reads the committed fence without waiting on the row.
      const answer = await click(scheduledId);
      await settle();
      expect((await stop).status).toBe("cancelled");
      await sql.unsafe(`drop trigger retry_expedite_gate on heartbeat_runs`);
      const stopped = (await runs()).find(row => row.id === scheduledId);
      // The Stop wins and the person is told: no accepted Retry on a run that never starts.
      const saved = answer.receipt.requestId ? await read(answer.receipt.requestId) : null;
      expect({ answer, stopped, saved }).toMatchObject({ answer: { status: 200, receipt: { accepted: false, stale: true, requestId: null } },
        stopped: { status: "cancelled", started_at: null }, saved: null });
      await runsOnce(scheduledId);
    } finally {
      await dispose();
    }
  }, 150_000);

  retryTest("leaves no joined receipt, and no accepted or scheduled answer, on a run Stop then cancels", async ({ databaseUrl }) => {
    const { server, sql, gate, waiting, runs, click, runsOnce, scheduledId, dispose } = await scheduledRun(databaseUrl);
    try {
      // Hold the write that adds Stop's startupCancellation fence. Before the fix it is Stop's second write, after a first
      // transaction committed the request alone. After the fix the request and the fence are one write, so none is committed.
      await sql.unsafe(`create trigger retry_fence_gate before update on heartbeat_runs
        for each row when (old.status='scheduled_retry' and new.result_json ? 'startupCancellation'
          and not coalesce(old.result_json ? 'startupCancellation', false)) execute function held_retry_gate('13680447')`);
      const fence = await gate(13680447);
      const stop = server.api<{ status: string }>("POST", `/heartbeat-runs/${scheduledId}/cancel`, {});
      await waiting(13680447);
      const held = (await sql`select status, result_json->'executionCancellation'->>'state' as requested,
        result_json ? 'startupCancellation' as fenced from heartbeat_runs where id=${scheduledId}`)[0];
      let answered = false;
      const pending = click(scheduledId).finally(() => { answered = true; });
      // The click is answered, or is waiting on Stop's transaction.
      await until("the click answered or waiting on Stop", async () => answered ||
        (await sql`select 1 from pg_locks where locktype='transactionid' and not granted`).length > 0);
      await fence();
      const answer = await pending;
      expect((await stop).status).toBe("cancelled");
      await sql.unsafe(`drop trigger retry_fence_gate on heartbeat_runs`);
      const told = (answer.receipt as { scheduledRetry?: { outcome: string; message: string } }).scheduledRetry;
      const joined = await sql`select id, status from agent_wakeup_requests
        where run_id=${scheduledId} and reason='task_retry' and status='coalesced'`;
      expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
      // No run is scheduled or started, so the person is not told one is, is not told the click was accepted, and no
      // receipt says the click joined the run.
      expect.soft(answer.receipt.accepted, JSON.stringify(answer)).toBe(false);
      expect.soft(told?.message ?? "", JSON.stringify(answer)).not.toMatch(/remains scheduled|promoted/i);
      expect.soft(joined, JSON.stringify(answer)).toEqual([]);
      // Stop's request is never committed without its fence: that is the gap a Retry can join the run in.
      expect.soft({ status: held!.status, requestedWithoutFence: held!.requested === "requested" && !held!.fenced })
        .toEqual({ status: "scheduled_retry", requestedWithoutFence: false });
      await runsOnce(scheduledId);
    } finally {
      await dispose();
    }
  }, 150_000);

  retryTest("keeps a budget Stop that fan-out committed when an ordinary Stop lands before its delivery", async ({ databaseUrl }) => {
    const { server, sql, gate, waiting, runs, scheduledId, dispose, companyId, agentId } = await scheduledRun(databaseUrl);
    const budgetDb = createDb(databaseUrl, { maxConnections: 3 });
    try {
      // Drain the source run's own budget evaluation before the direct writes below, so the budget worker
      // cannot evaluate this policy and overrun cost and advance its enforcement version ahead of the
      // version-1 fan-out.
      await until("source budget evaluation drained", async () => {
        await flushBudgetEvaluationWork(budgetDb, { companyId });
        return (await sql`select 1 from budget_evaluation_work where company_id=${companyId}`).length === 0;
      });
      // A real policy that is already over its limit. Its enforcement is marked delivered, so no worker repeats it.
      const [policy] = await budgetDb.insert(budgetPolicies).values({ companyId, scopeType: "agent", scopeId: agentId,
        windowKind: "lifetime", amount: 1, enforcementVersion: 1, enforcementDeliveredVersion: 1 }).returning();
      await budgetDb.insert(costEvents).values({ companyId, agentId, provider: "test", model: "overrun",
        inputTokens: 1, outputTokens: 1, costCents: 2, occurredAt: new Date() });
      // Hold every later write of Stop's fence data, once a budget Stop is committed on a run: the budget delivery's
      // attempt record, and the fence writes of Stop and of the server's own cancellation recovery. The hold is
      // statement-level, so it locks no run row and Stop's first transaction can run. Stop's first write carries no
      // such text, and the fan-out's own fence write runs before any budget Stop is committed, so neither is held.
      await sql.unsafe(`create function held_budget_gate() returns trigger language plpgsql as $$begin
        if exists (select 1 from heartbeat_runs where result_json->'startupCancellation' ? 'budgetEnforcement')
          and (position('budgetEnforcement,lastAttemptAt' in current_query()) > 0
            or position('jsonb_build_object(''startupCancellation''' in current_query()) > 0)
        then perform pg_advisory_xact_lock(13680448); end if; return null; end$$;
        create trigger retry_budget_gate before update of result_json on heartbeat_runs
          for each statement execute function held_budget_gate()`);
      const hold = await gate(13680448);
      // The budget fan-out commits its Stop on the scheduled run, then waits at its delivery write.
      const budget = heartbeatService(budgetDb).cancelBudgetScopeWork({ companyId, scopeType: "agent", scopeId: agentId,
        enforcement: { policyId: policy!.id, version: 1 } }).then(() => null, (error: unknown) => error);
      await waiting(13680448);
      const committed = (await sql`select result_json->'startupCancellation'->'budgetEnforcement' as intent
        from heartbeat_runs where id=${scheduledId}`)[0];
      expect(committed!.intent, "the fan-out committed its Stop").toMatchObject({ companyId, scopeType: "agent", scopeId: agentId,
        policyId: policy!.id, version: 1 });
      // A board Stop lands in that gap. Its first transaction commits; it then waits at its own fence write.
      const stop = server.api<{ status: string }>("POST", `/heartbeat-runs/${scheduledId}/cancel`, {});
      await until("Stop's first write", async () => (await sql`select 1 from heartbeat_runs where id=${scheduledId}
        and result_json ? 'executionCancellation'`).length > 0);
      await hold();
      expect((await stop).status).toBe("cancelled");
      const delivery = await budget;
      await sql.unsafe(`drop trigger retry_budget_gate on heartbeat_runs; drop function held_budget_gate()`);
      const [saved] = await sql`select status, result_json->'startupCancellation'->'budgetEnforcement' as intent
        from heartbeat_runs where id=${scheduledId}`;
      expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
      // The ordinary Stop leaves the committed budget Stop on the run, and the budget Stop is then delivered.
      expect.soft(saved!.intent, JSON.stringify({ delivery: String(delivery) })).toMatchObject({ companyId, scopeType: "agent",
        scopeId: agentId, policyId: policy!.id, version: 1, deliveredAt: expect.any(String) });
      expect.soft(delivery, "the budget delivery finished").toBeNull();
    } finally {
      try { await budgetDb.$client.end({ timeout: 1 }); } finally { await dispose(); }
    }
  }, 150_000);
});
