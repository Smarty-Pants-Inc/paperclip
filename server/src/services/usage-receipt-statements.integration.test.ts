import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, budgetEvaluationWork, budgetPolicies, companies, costEvents, createDb, databaseStatementCount, heartbeatRuns, runUsageReceipts, type Db } from "@paperclipai/db";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { flushBudgetEvaluationWork } from "./budgets.js";
import { createNativeUsageDelivery } from "./native-runtime/native-usage-delivery.js";
import { accountRunCost } from "./run-cost-accounting.js";
import { persistUsageReceipt, type UsageReceiptEnvelope } from "./usage-receipts.js";

// Real code on a real database. A live native run reports usage on every model response, on its turn start and on its turn end; each
// one is persisted through createNativeUsageDelivery -> persistUsageReceipt. Every statement it sends is the controller's pool wait.
describe("database statements of a usage report", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("usage-receipt-statements-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  const billing = { provider: "openai", biller: "openai", billingType: "metered_api" as const };
  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), runnerInstanceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Usage statements", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Producer", adapterType: "paperclip_runner" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", status: "running", runtimeMode: "native",
      costAccountingPending: true, runnerInstanceId });
    return { companyId, agentId, runId, runnerInstanceId, provider: { kind: "codex" as const, model: "test-model" }, billing };
  }
  const event = (input: { runId: string; runnerInstanceId: string }, sequence: number, type: string, costUsd = 0.25, turnId = "turn-1"): PrpEvent => ({
    schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: input.runnerInstanceId,
    sourceEventId: `usage-${sequence}`, sourceSeq: sequence, priority: 0, runId: input.runId,
    normalizedSessionId: "session-1", turnId, emittedAt: new Date().toISOString(), eventType: type,
    payload: type === "usage.reported" ? { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: { inputTokens: 120 * sequence, outputTokens: 10 * sequence, providerCostUsd: costUsd } } : {},
  } as PrpEvent);
  const statements = async (work: () => Promise<unknown>) => { const before = databaseStatementCount(); await work(); return databaseStatementCount() - before; };
  const run = (runId: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);

  it("persists an event of a live run in at most four statements when its cost did not change", async () => {
    const input = await seed();
    const delivery = await createNativeUsageDelivery(db, input);
    await delivery.capture(event(input, 1, "usage.reported", 0.25));
    // A turn start and a token-only report change no money.
    const started = await statements(() => delivery.capture(event(input, 2, "turn.started")));
    const again = await statements(() => delivery.capture(event(input, 3, "usage.reported", 0.25)));
    expect({ started, again }).toEqual({ started: expect.any(Number), again: expect.any(Number) });
    expect(Math.max(started, again)).toBeLessThanOrEqual(4);
  });

  it("persists a report that changes the run's cost in at most five statements", async () => {
    const input = await seed();
    const delivery = await createNativeUsageDelivery(db, input);
    await delivery.capture(event(input, 1, "usage.reported", 0.25));
    const counts: number[] = [];
    for (const [index, cost] of [0.5, 0.75, 1].entries()) counts.push(await statements(() => delivery.capture(event(input, index + 2, "usage.reported", cost))));
    expect(Math.max(...counts)).toBeLessThanOrEqual(5);
  });

  // The money guards: what the statements may never cost.
  const receipts = (input: { companyId: string; runId: string }) => db.select().from(runUsageReceipts).where(and(
    eq(runUsageReceipts.companyId, input.companyId), eq(runUsageReceipts.runId, input.runId)));
  const envelope = (input: Awaited<ReturnType<typeof seed>>, sourceId: string, sequence: number, costUsd: number): UsageReceiptEnvelope => ({
    schema: "paperclip/accounting-receipt/v1", id: randomUUID(), companyId: input.companyId, runId: input.runId, adapterType: "paperclip_runner",
    sourceId, sequence, receivedAt: new Date().toISOString(),
    producerEvent: { sourceEventId: `raced-${sequence}`, turnId: "turn-1", eventType: "usage.reported" },
    receipt: { ...billing, model: "test-model", usage: { inputTokens: 100 * sequence, outputTokens: 10 * sequence }, usageBasis: "per_run", complete: false, costUsd },
    liveCostCents: String(Math.round(costUsd * 100)),
  });

  it("never counts a redelivered usage report twice, and still refuses a different report under the same sequence", async () => {
    const input = await seed();
    const delivery = await createNativeUsageDelivery(db, input);
    await delivery.capture(event(input, 1, "usage.reported", 0.25));
    await delivery.capture(event(input, 2, "usage.reported", 0.5));
    const [saved] = (await receipts(input)).filter(row => row.sequence === 2);
    const before = await run(input.runId);
    await persistUsageReceipt(db, saved!.receiptJson as UsageReceiptEnvelope);
    await persistUsageReceipt(db, saved!.receiptJson as UsageReceiptEnvelope);
    expect(await receipts(input)).toHaveLength(2);
    expect((await run(input.runId)).usageJson).toEqual(before.usageJson);
    const changed = { ...(saved!.receiptJson as UsageReceiptEnvelope), receipt: { ...(saved!.receiptJson as UsageReceiptEnvelope).receipt, costUsd: 9 } };
    await expect(persistUsageReceipt(db, changed)).rejects.toThrow("Conflicting usage checkpoint replay");
    await delivery.capture(event(input, 3, "turn.completed"));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, input.runId));
    expect(await accountRunCost(db, input.runId)).toBe(true);
    await persistUsageReceipt(db, saved!.receiptJson as UsageReceiptEnvelope);
    expect((await db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, input.runId))).map(row => row.costCents)).toEqual([50]);
  });

  it("stops the agent at the same budget threshold, not before it, whatever the events between", async () => {
    const input = await seed();
    const delivery = await createNativeUsageDelivery(db, input);
    await db.insert(budgetPolicies).values({ companyId: input.companyId, scopeType: "agent", scopeId: input.agentId,
      metric: "billed_cents", windowKind: "lifetime", amount: 100, notifyEnabled: false });
    const held = async () => (await db.select().from(agents).where(eq(agents.id, input.agentId)))[0]!.lifecycleHolds.includes("budget");
    await delivery.capture(event(input, 1, "turn.started"));
    await delivery.capture(event(input, 2, "usage.reported", 0.25));
    await delivery.capture(event(input, 3, "usage.reported", 0.6));
    await delivery.capture(event(input, 4, "usage.reported", 0.6));
    await flushBudgetEvaluationWork(db, { companyId: input.companyId });
    expect(await held()).toBe(false);
    await delivery.capture(event(input, 5, "usage.reported", 0.99));
    await flushBudgetEvaluationWork(db, { companyId: input.companyId });
    expect(await held()).toBe(false);
    await delivery.capture(event(input, 6, "turn.started"));
    await delivery.capture(event(input, 7, "usage.reported", 1.2));
    await flushBudgetEvaluationWork(db, { companyId: input.companyId });
    expect(await held()).toBe(true);
  });

  it("loses no receipt when two usage reports of one run race", async () => {
    const input = await seed();
    await createNativeUsageDelivery(db, input);
    const sourceId = (await run(input.runId)).usageJson!.accountingReceiptSourceId as string;
    await Promise.all([persistUsageReceipt(db, envelope(input, sourceId, 2, 0.5)), persistUsageReceipt(db, envelope(input, sourceId, 1, 0.25))]);
    expect((await receipts(input)).map(row => row.sequence).sort()).toEqual([1, 2]);
    expect((await run(input.runId)).usageJson).toMatchObject({ accountingReceiptSequence: 2, budgetExposure: { sequence: 2, costCents: "50.0000000" } });
    expect((await db.select().from(budgetEvaluationWork).where(eq(budgetEvaluationWork.companyId, input.companyId))).length).toBeGreaterThan(0);
  });

  const pendingWork = (input: { companyId: string }) => db.select().from(budgetEvaluationWork).where(eq(budgetEvaluationWork.companyId, input.companyId)).then(rows => rows.length);

  it("queues the budget's evaluation when a report changes the run's money, and not when it does not", async () => {
    const input = await seed();
    const delivery = await createNativeUsageDelivery(db, input);
    await delivery.capture(event(input, 1, "usage.reported", 0.25));
    expect(await pendingWork(input)).toBe(1);
    await flushBudgetEvaluationWork(db, { companyId: input.companyId });
    expect(await pendingWork(input)).toBe(0);
    await delivery.capture(event(input, 2, "turn.started"));
    await delivery.capture(event(input, 3, "usage.reported", 0.25));
    expect(await pendingWork(input)).toBe(0);
    await delivery.capture(event(input, 4, "usage.reported", 0.5));
    expect(await pendingWork(input)).toBe(1);
    // A run that has ended is always queued: its exposure is read as pending terminal accounting.
    await flushBudgetEvaluationWork(db, { companyId: input.companyId });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, input.runId));
    await delivery.capture(event(input, 5, "turn.completed"));
    expect(await pendingWork(input)).toBe(1);
  });

  it("still answers not-found, as a 404, for a company or a run that does not exist", async () => {
    const input = await seed();
    await createNativeUsageDelivery(db, input);
    const sourceId = (await run(input.runId)).usageJson!.accountingReceiptSourceId as string;
    await expect(persistUsageReceipt(db, { ...envelope(input, sourceId, 1, 0.25), companyId: randomUUID() })).rejects.toMatchObject({ status: 404 });
    await expect(persistUsageReceipt(db, { ...envelope(input, sourceId, 1, 0.25), runId: randomUUID() })).rejects.toMatchObject({ status: 404 });
    expect(await receipts(input)).toHaveLength(0);
  });

  it("stops the company at exactly the budget, with two runs of the company reporting", async () => {
    // Two agents of one company, a run each, and a company budget of 100 cents: 60 + 39 is below it, 60 + 40 is exactly it.
    const first = await seed();
    const secondAgentId = randomUUID(), secondRunId = randomUUID(), secondRunner = randomUUID();
    await db.insert(agents).values({ id: secondAgentId, companyId: first.companyId, name: "Second producer", adapterType: "paperclip_runner" });
    await db.insert(heartbeatRuns).values({ id: secondRunId, companyId: first.companyId, agentId: secondAgentId, invocationSource: "on_demand", status: "running",
      runtimeMode: "native", costAccountingPending: true, runnerInstanceId: secondRunner });
    const second = { ...first, agentId: secondAgentId, runId: secondRunId, runnerInstanceId: secondRunner };
    const deliveryA = await createNativeUsageDelivery(db, first), deliveryB = await createNativeUsageDelivery(db, second);
    await db.insert(budgetPolicies).values({ companyId: first.companyId, scopeType: "company", scopeId: first.companyId,
      metric: "billed_cents", windowKind: "lifetime", amount: 100, notifyEnabled: false });
    const held = async () => (await db.select().from(companies).where(eq(companies.id, first.companyId)))[0]!.pauseReason === "budget";
    await Promise.all([deliveryA.capture(event(first, 1, "usage.reported", 0.6)), deliveryB.capture(event(second, 1, "usage.reported", 0.39))]);
    await flushBudgetEvaluationWork(db, { companyId: first.companyId });
    expect(await held()).toBe(false);
    await deliveryB.capture(event(second, 2, "usage.reported", 0.4));
    await flushBudgetEvaluationWork(db, { companyId: first.companyId });
    expect(await held()).toBe(true);
  });
});
