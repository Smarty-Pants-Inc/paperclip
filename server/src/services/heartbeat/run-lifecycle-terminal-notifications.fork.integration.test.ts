// test-budget:allow-standalone-db: isolate the database-wide LISTEN stream from unrelated work
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, companies, costEvents, createDb, heartbeatRuns, issues, startEmbeddedPostgresTestDatabase,
  getEmbeddedPostgresTestSupport, type Db } from "@paperclipai/db";
import { DATABASE_WORK_CHANNEL } from "@paperclipai/db/work-signals";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { startCrossProcessWork } from "../cross-process-work.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { emitAgentTaskRun } from "../agent-task-run-telemetry.js";
import { createNativeUsageDelivery } from "../native-runtime/native-usage-delivery.js";
import { accountRunCost } from "../run-cost-accounting.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("terminal run notifications across controllers", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db, listener: Db;
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator>;
  let stop: () => Promise<void>;
  let lifecycle: ReturnType<typeof createHeartbeatLifecycle>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
  const topics: string[] = [];
  const barriers = new Map<string, () => void>();

  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("paperclip-terminal-signals-");
    db = createDb(pg.connectionString);
    listener = createDb(pg.connectionString);
    coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true,
      onError: error => { throw error; } });
    stop = await startCrossProcessWork(db, pg.connectionString);
    await listener.$client.listen(DATABASE_WORK_CHANNEL, payload => {
      const { topic } = JSON.parse(payload);
      const resolve = barriers.get(topic);
      if (resolve) { barriers.delete(topic); resolve(); }
      else topics.push(topic);
    });
    lifecycle = createHeartbeatLifecycle(db, {
      emitTerminalAgentTaskRun: (run, previous) => { if (previous !== run.status) void emitAgentTaskRun(db, run); },
    } as HeartbeatLifecycleDependencies);
    await db.insert(companies).values({ id: companyId, name: "Terminal", issuePrefix: "TRM" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Task owner", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Finish", status: "in_progress", assigneeAgentId: agentId });
  }, 90_000);

  afterAll(async () => {
    await stop?.();
    await coordinator?.stop();
    await listener?.$client.end();
    await db?.$client.end();
    await pg?.cleanup();
  });

  async function received() {
    // PostgreSQL delivers committed notifications in commit order. This later
    // commit fences even the empty result, without a timing assumption.
    const topic = randomUUID();
    const arrived = new Promise<void>(resolve => barriers.set(topic, resolve));
    await db.execute(sql`select pg_notify(${DATABASE_WORK_CHANNEL}, ${JSON.stringify({ version: 1, origin: randomUUID(), topic })})`);
    await arrived;
    return topics.splice(0);
  }

  async function seed(status: "running" | "succeeded") {
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status, invocationSource: "on_demand",
      runtimeMode: "native", nativeIssueId: issueId, contextSnapshot: { issueId }, startedAt: new Date(),
      finishedAt: status === "succeeded" ? new Date() : null, resultJson: { summary: "Projected" } }).returning();
    await received();
    return run!;
  }

  it("does not wake any other controller for an already projected success", async () => {
    const run = await seed("succeeded");
    const result = await lifecycle.setRunStatusIfRunning(run.id, "succeeded", { resultJson: { summary: "Late" } });
    expect(result).toMatchObject({ updated: false, run: { id: run.id, status: "succeeded", resultJson: run.resultJson } });
    expect(await received()).toEqual([]);
  });

  it("charges late native usage exactly once after skipping an already projected success", async () => {
    const run = await seed("succeeded");
    const runnerInstanceId = randomUUID(), normalizedSessionId = randomUUID();
    await db.update(heartbeatRuns).set({ runnerInstanceId, nativeSessionId: normalizedSessionId,
      usageJson: { ledgerScope: { issueId } } }).where(eq(heartbeatRuns.id, run.id));
    const delivery = await createNativeUsageDelivery(db, { companyId, runId: run.id, runnerInstanceId,
      provider: { kind: "codex", model: "test-model" }, billing: { provider: "openai", biller: "openai", billingType: "metered_api" } });
    const charges = () => db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, run.id));
    const saved = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)).then(rows => rows[0]);
    await received();
    const skipped = await lifecycle.setRunStatusIfRunning(run.id, "succeeded", { costAccountingPending: true });
    expect(skipped).toMatchObject({ updated: false, run: { status: "succeeded", costAccountingPending: false } });
    expect(await received()).toEqual([]);
    expect(await charges()).toHaveLength(0);

    const source = { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
      runId: run.id, normalizedSessionId, turnId: "late", priority: 0, emittedAt: new Date().toISOString() } as const;
    await delivery.capture({ ...source, sourceSeq: 1, sourceEventId: "usage", eventType: "usage.reported", payload: {
      runDeltaAvailable: true, runDeltaBasis: "run", runDelta: { inputTokens: 120, outputTokens: 10, providerCostUsd: 0.25 },
    } });
    await delivery.capture({ ...source, sourceSeq: 2, sourceEventId: "done", eventType: "turn.completed", payload: {} });
    expect(await received()).toContain(DELIVERY_QUEUES.accounting);
    expect(await saved()).toMatchObject({ costAccountingPending: true, costAccountedAt: null });
    expect(await accountRunCost(db, run.id)).toBe(true);
    const ledger = await charges();
    expect(ledger).toEqual([expect.objectContaining({ companyId, agentId, issueId, billingType: "metered_api",
      inputTokens: 120, outputTokens: 10, costCents: 25 })]);
    const settled = await saved();
    expect(settled).toMatchObject({ status: "succeeded", costAccountingPending: false, costAccountedAt: expect.any(Date) });
    expect(await accountRunCost(listener, run.id)).toBe(false);
    expect(await charges()).toEqual(ledger);
    expect(await saved()).toEqual(settled);
  });

  it("still wakes for a real terminal transition, an allowed same-status patch and cost settlement", async () => {
    const run = await seed("running");
    const terminal = await lifecycle.setRunStatusIfRunning(run.id, "succeeded", { finishedAt: new Date() });
    expect(terminal.updated).toBe(true);
    expect(await received()).toEqual(expect.arrayContaining([DELIVERY_QUEUES.accounting, DELIVERY_QUEUES.nativeRunProjection]));
    const enriched = await lifecycle.setRunStatusFromLive(run.id, "succeeded", ["succeeded"], {
      logBytes: 42, costAccountingPending: true, usageJson: { ledgerScope: { issueId }, accountingReceiptReady: true },
    });
    expect(enriched).toMatchObject({ updated: true, run: { logBytes: 42 } });
    expect(await received()).toContain(DELIVERY_QUEUES.accounting);
    expect(await accountRunCost(db, run.id)).toBe(true);
    expect(await received()).toContain(DELIVERY_QUEUES.queuedRunDispatch);
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    expect(saved).toMatchObject({ status: "succeeded", logBytes: 42, costAccountingPending: false });
  });
});
