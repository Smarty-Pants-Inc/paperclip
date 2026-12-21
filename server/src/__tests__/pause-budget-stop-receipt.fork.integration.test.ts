// test-budget:allow-standalone-db: fork-only deterministic lever for the budget Stop delivery receipt race.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, budgetIncidents, budgetPolicies, companies, costEvents, createDb, heartbeatRuns,
  issues, nativeRunFinalizations, projects } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/error-handler.js";
import { heartbeatService } from "../services/heartbeat.js";
import { notifyNativeCancellation } from "../services/native-runtime/native-cancellation-delivery.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

suite("a budget Stop committed while a Pause waits on a silent sibling (deterministic lever)", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-pause-budget-receipt-lever-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });
  afterEach(() => vi.unstubAllEnvs());

  async function newAgentWithPendingRuns(companyId: string) {
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Coder ${agentId.slice(0, 4)}`, role: "engineer",
      status: "running", lifecycleState: "ready", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/claude-opus-5-5", piRpcThinkingLevel: "high" },
      permissions: {}, runtimeConfig: { heartbeat: { enabled: false } } });
    const runIds: string[] = [];
    for (let index = 0; index < 2; index++) {
      const runId = randomUUID();
      runIds.push(runId);
      const issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", priority: "medium",
        assigneeAgentId: agentId });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, issueId,
        status: "running", invocationSource: "on_demand", runtimeMode: "native", runtimeModeResolvedAt: new Date(),
        scopeKind: "issue", startedAt: new Date(), contextSnapshot: { issueId } });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed",
        controllerBootId: "other-controller", controllerGeneration: 1, leaseOwner: "other-owner",
        leaseExpiresAt: new Date(Date.now() + 120_000) });
    }
    return { agentId, runIds: runIds as [string, string] };
  }

  function pauseApp(companyId: string) {
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", userId: "board", source: "local_implicit",
      isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
    app.use("/api", agentRoutes(db)); app.use(errorHandler);
    return app;
  }

  let refusals = 0;
  async function failUpdatesOf(id: string, message: string, when = "true") {
    const name = `lever_fail_${id.replace(/-/g, "")}_${++refusals}`;
    await db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if old.id = '${id}' and (${when}) then raise exception '${message}'; end if; return new; end $$`));
    await db.execute(sql.raw(`create trigger ${name} before update on heartbeat_runs for each row execute function ${name}()`));
    return async () => {
      await db.execute(sql.raw(`drop trigger ${name} on heartbeat_runs`));
      await db.execute(sql.raw(`drop function ${name}()`));
    };
  }

  async function ownerAcknowledges(companyId: string, runId: string) {
    for (let i = 0; i < 200; i++) {
      const [row] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      if ((row?.result as { nativeCancellation?: { intentId?: string } } | null)?.nativeCancellation?.intentId) break;
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    await db.transaction(async tx => {
      await notifyNativeCancellation(tx, runId);
      await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{nativeCancellation}',
        ${heartbeatRuns.resultJson}->'nativeCancellation' || ${JSON.stringify({ dispatchState: "acknowledged", dispatched: true,
          acknowledgementAuditId: randomUUID() })}::jsonb)` }).where(eq(heartbeatRuns.id, runId));
    });
  }

  it("keeps the receipt when the budget fence commits after the Pause's stale read and before its terminal write", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip",
      issuePrefix: `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
    const { agentId, runIds: [acknowledging, silent] } = await newAgentWithPendingRuns(companyId);
    const [project] = await db.insert(projects).values({ companyId, name: "Over budget" }).returning();
    await db.update(issues).set({ projectId: project!.id }).where(eq(issues.assigneeAgentId, agentId));
    const [policy] = await db.insert(budgetPolicies).values({ companyId, scopeType: "project", scopeId: project!.id,
      windowKind: "lifetime", amount: 1, hardStopEnabled: true, isActive: true, enforcementVersion: 1 }).returning();
    await db.insert(costEvents).values({ companyId, agentId, projectId: project!.id, provider: "test", model: "overrun",
      inputTokens: 1, outputTokens: 1, costCents: 2, occurredAt: new Date() });
    await db.insert(budgetIncidents).values({ companyId, policyId: policy!.id, scopeType: "project",
      scopeId: project!.id, metric: "billed_cents", windowKind: "lifetime", windowStart: new Date(Date.now() - 86_400_000),
      windowEnd: new Date(Date.now() + 86_400_000), thresholdType: "hard", amountLimit: 1, amountObserved: 2,
      createdAt: new Date(Date.now() - 60_000) });
    const scope = { companyId, scopeType: "project" as const, scopeId: project!.id,
      enforcement: { policyId: policy!.id, version: 1 } };
    const delivery = "(new.result_json #> '{startupCancellation,budgetEnforcement,lastAttemptAt}') is not null";
    const allowDelivery = await Promise.all([acknowledging, silent].map(id =>
      failUpdatesOf(id, "budget delivery not reached", delivery)));

    // Lever 1: the run's owner acknowledges the native Stop with the intent, so the Pause's first pass
    // treats it as acknowledged and continues to its terminal write.
    const ackFn = `lever_ack_${acknowledging.replace(/-/g, "")}`;
    await db.execute(sql.raw(`create function ${ackFn}() returns trigger language plpgsql as $$ begin
      if new.id = '${acknowledging}' and new.result_json->'nativeCancellation'->>'dispatchState' = 'pending'
        and old.result_json->'nativeCancellation'->>'intentId' is distinct from new.result_json->'nativeCancellation'->>'intentId' then
        new.result_json = jsonb_set(new.result_json, '{nativeCancellation}',
          (new.result_json->'nativeCancellation') || '{"dispatchState":"acknowledged","dispatched":true,"acknowledgementAuditId":"lever-ack"}'::jsonb);
      end if; return new; end $$;`));
    await db.execute(sql.raw(`create trigger ${ackFn} before update on heartbeat_runs for each row execute function ${ackFn}()`));

    // Lever 2: hold only the terminal status UPDATE until the budget fence has committed.
    const holdFn = `lever_hold_${acknowledging.replace(/-/g, "")}`;
    await db.execute(sql.raw(`create function ${holdFn}() returns trigger language plpgsql as $$
      declare started timestamptz := clock_timestamp(); fenced boolean; begin
      if current_query() ilike 'update "heartbeat_runs" set "status" =%' then
        loop
          execute 'select exists (select 1 from heartbeat_runs where id = $1 and result_json #> ''{startupCancellation,budgetEnforcement}'' is not null)'
            into fenced using '${acknowledging}'::uuid;
          exit when fenced;
          if clock_timestamp() - started > interval '15 seconds' then raise exception 'lever: budget fence did not commit'; end if;
          perform pg_sleep(0.01);
        end loop;
      end if; return null; end $$;`));
    await db.execute(sql.raw(`create trigger ${holdFn} before update on heartbeat_runs for each statement execute function ${holdFn}()`));

    let budgetFencedAt = 0;
    const budgetStop = (async () => {
      await ownerAcknowledges(companyId, acknowledging);
      await expect(heartbeatService(db).cancelBudgetScopeWork(scope)).rejects.toThrow("Budget cancellation delivery remains pending");
      budgetFencedAt = Date.now();
      for (const allow of allowDelivery) await allow();
    })();
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    const pauseAnsweredAt = Date.now();
    await budgetStop;

    expect(budgetFencedAt).toBeGreaterThan(0);
    expect(budgetFencedAt).toBeLessThan(pauseAnsweredAt);
    const [row] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, acknowledging));
    const intent = (row?.result as { startupCancellation?: { budgetEnforcement?: Record<string, unknown> } } | null)
      ?.startupCancellation?.budgetEnforcement;
    const budgetScope = { companyId, scopeType: "project", scopeId: project!.id, policyId: policy!.id, version: 1 };
    expect(pause.status).toBe(202);
    expect(pause.body.stop.runIds).toEqual([silent]);
    expect(row?.status).toBe("cancelled");
    expect(intent).toMatchObject({ ...budgetScope, deliveredAt: expect.any(String) });
  }, 90_000);
});
