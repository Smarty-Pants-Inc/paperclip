import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, budgetPolicies, companies, costEvents, createDb, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { budgetService, flushBudgetEvaluationWork } from "../services/budgets.js";
import { accountRunCost } from "../services/run-cost-accounting.js";
import { reserveRunBudget } from "../services/budget-reservations.js";
import { createNativeUsageDelivery } from "../services/native-runtime/native-usage-delivery.js";
import { QUALIFIED_PI_RPC_PROFILE, type PrpEvent } from "../vendor/paperclip-runner/index.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("Pi RPC compaction budget admission", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pi-rpc-compaction-budget-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => { await database?.cleanup(); });

  it("keeps a Pi RPC compaction run's measured priced charge and does not hard-stop the default budget", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Chaos Lab", issuePrefix: "CHA" });
    await db.insert(agents).values([
      { id: agentId, companyId, name: "Pi", role: "engineer", status: "idle", adapterType: "paperclip_runner" },
      { id: otherAgentId, companyId, name: "Codex", role: "engineer", status: "idle", adapterType: "paperclip_runner" },
    ]);
    await db.insert(budgetPolicies).values({ companyId, scopeType: "company", scopeId: companyId,
      metric: "billed_cents", windowKind: "calendar_month_utc", amount: 2000 });
    const runnerInstanceId = randomUUID(), normalizedSessionId = randomUUID(), turnId = randomUUID();
    const [issue] = await db.insert(issues).values({ companyId, title: "Pi work", assigneeAgentId: agentId }).returning();
    const [{ id: runId }] = await db.insert(heartbeatRuns).values({ companyId, agentId, runnerInstanceId,
      status: "running", runtimeMode: "native", scopeKind: "issue", issueId: issue.id, nativeIssueId: issue.id,
      startedAt: new Date(), contextSnapshot: { issueId: issue.id } }).returning();
    await reserveRunBudget(db, companyId, runId, null, { issueId: issue.id });
    const events: PrpEvent[] = [];
    const emit = (eventType: PrpEvent["eventType"], payload: PrpEvent["payload"] = {}) => {
      events.push({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
        sourceEventId: randomUUID(), sourceSeq: events.length + 1, priority: 0, runId, normalizedSessionId,
        emittedAt: new Date().toISOString(), eventType, turnId, payload });
    };
    const marker = { summaryUsage: "unknown", accountingUsageLost: true };
    emit("turn.started");
    emit("usage.reported", { runDeltaAvailable: true, runDeltaBasis: "run",
      runDelta: { inputTokens: 1000, outputTokens: 100, cacheReadTokens: 0, cacheWriteTokens: 0, providerCostUsd: 0.5 } });
    emit("usage.reported", { runDeltaAvailable: false, runDelta: {}, ...marker });
    emit("usage.reported", { runDeltaAvailable: true, runDeltaBasis: "run",
      runDelta: { inputTokens: 2000, outputTokens: 200, cacheReadTokens: 0, cacheWriteTokens: 0, providerCostUsd: 0.99 }, ...marker });
    emit("turn.completed");
    const delivery = await createNativeUsageDelivery(db, { companyId, runId, runnerInstanceId,
      billing: { provider: "openrouter", biller: "openrouter", billingType: "metered_api" },
      provider: { kind: "pi_rpc", profile: QUALIFIED_PI_RPC_PROFILE, piRpcThinkingLevel: "xhigh", model: "openrouter/some-model" } });
    for (const event of events) await delivery.capture(event);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    expect(await accountRunCost(db, runId)).toBe(true);
    const [settled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(settled.usageJson).toMatchObject({ inputTokens: 2000, outputTokens: 200, accountingUsageLost: true });
    await budgetService(db).evaluateAffectedScopes(companyId, agentId, null);
    await flushBudgetEvaluationWork(db);
    const [company] = await db.select().from(companies).where(eq(companies.id, companyId));
    expect(company).toMatchObject({ status: "active", pauseReason: null });
    expect(await budgetService(db).getInvocationBlock(companyId, otherAgentId)).toBeNull();
    const [{ id: nextRunId }] = await db.insert(heartbeatRuns).values({ companyId, agentId: otherAgentId, status: "queued" }).returning();
    await expect(reserveRunBudget(db, companyId, nextRunId, null)).resolves.toMatchObject({ reused: false });
    expect(await db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, runId)))
      .toMatchObject([{ costStatus: "reported", costCents: 99, inputTokens: 2000, outputTokens: 200 }]);
  });
});
