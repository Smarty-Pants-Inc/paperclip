// Fork-only: the outcomes a scheduled run keeps after Stop cancels it, including a budget Stop.
// Real server, real Postgres, real HTTP routes and a real local process agent; nothing mocked.
// Ordering is by PostgreSQL advisory locks only.
import { budgetPolicies, costEvents, createDb } from "@paperclipai/db";
import { expect } from "vitest";
import { flushBudgetEvaluationWork } from "../services/budgets.js";
import { heartbeatService } from "../services/heartbeat.js";
import { describeFencedRetry, retryTest, scheduledRun, until } from "./task-retry-fenced-scheduled-run-fixture.js";

describeFencedRetry(() => {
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
        (await sql`select 1 from pg_locks where pid in (select pid from pg_stat_activity where datname = current_database()) and locktype='transactionid' and not granted`).length > 0);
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
