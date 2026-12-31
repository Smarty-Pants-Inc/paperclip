// Fork: a run's list-price value is a figure of its own on its cost event. It never counts as money spent.
// It sits behind the instance's enableWorkCosting switch. Every case runs with the switch off and on: off is today.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, desc, eq, ne } from "drizzle-orm";
import request from "supertest";
import { beforeAll, describe, expect, it } from "vitest";
import { agents, costAdjustments, costEvents, heartbeatRuns, instanceSettings, issues, nativeRunFinalizations, runUsageReceipts } from "@paperclipai/db";
import type { AdapterExecutionResult, AdapterUsageCheckpoint } from "@paperclipai/adapter-utils";
import type { PrpEvent } from "../vendor/paperclip-runner/index.js";
import { costRoutes } from "../routes/costs.js";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { budgetService, flushBudgetEvaluationWorkPage } from "../services/budgets.js";
import { readCustomerSuccessResource } from "../services/customer-success-inspection.js";
import { NATIVE_LOST_TURN_USAGE_EVIDENCE } from "../services/native-runtime/native-usage-accounting.js";
import { createNativeUsageDelivery } from "../services/native-runtime/native-usage-delivery.js";
import { accountRunCost, createCostAccountingReconciler } from "../services/run-cost-accounting.js";
import { createRunUsageRecorder, replayUsageReceipts } from "../services/usage-receipts.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

type Tokens = { inputTokens: number; cacheReadTokens?: number; cacheWriteTokens?: number; outputTokens: number; providerCostUsd?: number };
type Billing = { provider: string; biller: string; billingType: "metered_api" | "subscription_included" };

const ANTHROPIC_LOGIN: Billing = { provider: "anthropic", biller: "anthropic", billingType: "subscription_included" };
const ANTHROPIC_METERED: Billing = { provider: "anthropic", biller: "anthropic", billingType: "metered_api" };
const OPENAI_LOGIN: Billing = { provider: "openai", biller: "openai", billingType: "subscription_included" };
// What a gateway connection records for OpenAI models today.
const OPENAI_GATEWAY: Billing = { provider: "openai", biller: "unknown", billingType: "metered_api" };

// The runner's own split: ordinary input, cache reads, cache writes, output.
const TOKENS: Tokens = { inputTokens: 120_000, cacheReadTokens: 900_000, cacheWriteTokens: 40_000, outputTokens: 10_000 };

// By hand, in US cents, from the providers' pricing pages (read 2026-12-22):
//   opus 5.5 / 5.6   $4 in, $0.20 read, $8 one-hour write, $20 out:     48 + 18 + 32 + 20 = 118
//   sonnet 5.5 / 5.6 $2 in, $0.10 read, $4 one-hour write, $10 out:     24 +  9 + 16 + 10 =  59
//   gpt-6-luna       $0.10 in, $0.01 read, $0.125 write, $0.50 out:    1.2 + 0.9 + 0.5 + 0.5 = 3.1
//   gpt-6.3-astra    $8 in, $0.40 read, $10 write, $40 out:             96 + 36 + 40 + 40 = 212
const OPUS = 118, SONNET = 59, LUNA = 3.1, ASTRA = 212;

describe.each([{ mode: "off", on: false }, { mode: "on", on: true }])("a run's list price, with work costing $mode", ({ on }) => {
  const pg = useEmbeddedPostgres("run-list-price-");

  /** Through the real settings route, as an instance admin. */
  async function setWorkCosting(enabled: boolean) {
    const { actor } = await seedCompanyWithBoardAccess(pg.db, "Operator");
    await request(routeApp(pg.db, { ...actor, isInstanceAdmin: true }, instanceSettingsRoutes))
      .patch("/api/instance/settings/experimental").send({ enableWorkCosting: enabled }).expect(200);
  }
  // Off is what an instance has when nobody has touched the switch.
  beforeAll(async () => { if (on) await setWorkCosting(true); });

  async function company() {
    const seeded = await seedCompanyWithBoardAccess(pg.db, "List price");
    const agentId = randomUUID();
    await pg.db.insert(agents).values({ id: agentId, companyId: seeded.companyId, name: "Worker", role: "engineer",
      status: "idle", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {} });
    const api = request(routeApp(pg.db, seeded.actor, costRoutes));
    return { ...seeded, agentId, api, base: `/api/companies/${seeded.companyId}` };
  }
  type Company = Awaited<ReturnType<typeof company>>;

  /** What a run's claim saves while the switch is on: the turn of the switch it was claimed under. */
  async function claimed() {
    const [settings] = await pg.db.select().from(instanceSettings);
    const { enableWorkCosting, workCostingEnabledAt } = (settings?.experimental ?? {}) as Record<string, unknown>;
    return enableWorkCosting ? { workCostingTurn: workCostingEnabledAt } : {};
  }
  /** One finished native Pi run, through the real receipt path. */
  async function startRun(c: Company, model: string, billing: Billing, session: { id?: string; marked?: boolean | "partly" } = {}) {
    const runId = randomUUID(), runnerInstanceId = randomUUID();
    const sessionId = session.id ?? randomUUID();
    await pg.db.insert(heartbeatRuns).values({ id: runId, companyId: c.companyId, agentId: c.agentId, runnerInstanceId,
      invocationSource: "on_demand", status: "running", startedAt: new Date(), runtimeMode: "native", costAccountingPending: true, nativeSessionId: sessionId,
      // What the run's preparation saves of its account.
      contextSnapshot: { ...await claimed(), aiConnection: { identity: "gateway-key", ...(session.marked === true ? { subscriptionBacked: true } : {}) },
        ...(session.marked ? { workCostingMarked: session.marked === true ? "always" : "partly" } : {}) } });
    const delivery = await createNativeUsageDelivery(pg.db, { companyId: c.companyId, runId, runnerInstanceId, billing,
      provider: { kind: "pi_rpc", model } as Parameters<typeof createNativeUsageDelivery>[1]["provider"] });
    let sequence = 0;
    const send = (eventType: string, turnId: string, payload: unknown = {}) => delivery.capture({
      schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
      sourceEventId: `event-${++sequence}`, sourceSeq: sequence, priority: 0, runId, normalizedSessionId: sessionId,
      turnId, emittedAt: new Date().toISOString(), eventType, payload } as PrpEvent);
    const turn = async (tokens: Tokens, turnId = "turn-1") => {
      await send("turn.started", turnId);
      await send("usage.reported", turnId, { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: tokens });
      await send("turn.completed", turnId);
    };
    const settle = async (finishedAt = new Date()) => {
      await pg.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt }).where(eq(heartbeatRuns.id, runId));
      expect(await accountRunCost(pg.db, runId)).toBe(true);
    };
    const events = () => pg.db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, runId)).orderBy(costEvents.createdAt);
    return { runId, sessionId, send, turn, settle, events };
  }
  async function finishedRun(c: Company, model: string, billing: Billing, tokens: Tokens = TOKENS) {
    const run = await startRun(c, model, billing);
    await run.turn(tokens);
    await run.settle();
    const [event, ...rest] = await run.events();
    expect(rest).toEqual([]);
    return event!;
  }
  /** One finished run of a command-line adapter, through its own recorder. */
  async function finishedLocalRun(c: Company, receipt: Partial<AdapterUsageCheckpoint>, result?: Partial<AdapterExecutionResult>) {
    const runId = randomUUID(), directory = await mkdtemp(join(tmpdir(), "run-list-price-"));
    await pg.db.insert(heartbeatRuns).values({ id: runId, companyId: c.companyId, agentId: c.agentId, invocationSource: "on_demand",
      status: "running", startedAt: new Date(), runtimeMode: "legacy", costAccountingPending: true, contextSnapshot: await claimed() });
    const recorder = await createRunUsageRecorder(pg.db, { companyId: c.companyId, runId, adapterType: "claude_local" }, directory);
    await recorder.capture({ ...ANTHROPIC_LOGIN, usageBasis: "per_run", complete: true, model: "claude-opus-5-5", ...receipt });
    // What the adapter returns at its end. A native run's result has the sums, with a 0 where a count was missing.
    if (result) await recorder.complete({ exitCode: 0, signal: null, timedOut: false, ...ANTHROPIC_LOGIN, usageBasis: "per_run", model: "claude-opus-5-5", ...result });
    // A server that stopped between saving a receipt and clearing its file reads the file again, also an older server.
    const [journal] = await pg.db.select().from(runUsageReceipts).where(eq(runUsageReceipts.runId, runId)).orderBy(desc(runUsageReceipts.sequence)).limit(1);
    await writeFile(join(directory, `${journal!.id}.json`), JSON.stringify(journal!.receiptJson));
    expect(await replayUsageReceipts(pg.db, directory)).toEqual({ replayed: 1, failed: 0 });
    expect(JSON.stringify(journal!.receiptJson)).not.toMatch(/unreported/i);
    await pg.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    expect(await accountRunCost(pg.db, runId)).toBe(true);
    await rm(directory, { recursive: true, force: true });
    return pg.db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, runId)).orderBy(costEvents.model);
  }
  const listPrice = (event: { pricingProvenance: Record<string, unknown> | null }) =>
    event.pricingProvenance?.listPrice as { amountCents: string; card: string; cardVersion: string; precision: string; note: string } | undefined;
  const missing = (event: { pricingProvenance: Record<string, unknown> | null }) => event.pricingProvenance?.listPriceMissing;
  /** Each event's figure in cents. With the switch off there is none, and no trace of one. */
  function expectFigures(events: Array<{ pricingProvenance: Record<string, unknown> | null }>, cents: number[]) {
    if (on) expect(events.map(event => Number(listPrice(event)?.amountCents))).toEqual(cents);
    else expect(JSON.stringify(events)).not.toContain("listPrice");
  }
  function expectReason(event: { pricingProvenance: Record<string, unknown> | null }, reason: RegExp) {
    expect(listPrice(event)).toBeUndefined();
    if (on) expect(missing(event)).toMatch(reason);
    else expect(JSON.stringify(event)).not.toContain("listPrice");
  }

  it.each([
    { name: "a Claude login on Opus 5.5", model: "claude-opus-5-5", billing: ANTHROPIC_LOGIN, cents: OPUS, card: "claude-opus-5-5", precision: "upper" },
    { name: "a Claude login on Sonnet 5.5", model: "claude-sonnet-5-5", billing: ANTHROPIC_LOGIN, cents: SONNET, card: "claude-sonnet-5-5", precision: "upper" },
    { name: "a ChatGPT login on Luna", model: "gpt-6-luna", billing: OPENAI_LOGIN, cents: LUNA, card: "gpt-6-luna", precision: "lower" },
    { name: "a gateway run on Opus 5.5", model: "paperclip/claude-opus-5-5", billing: ANTHROPIC_METERED, cents: OPUS, card: "claude-opus-5-5", precision: "upper" },
    { name: "a gateway run on Sonnet 5.5", model: "paperclip/claude-sonnet-5-5", billing: ANTHROPIC_METERED, cents: SONNET, card: "claude-sonnet-5-5", precision: "upper" },
    { name: "a gateway run on Luna", model: "paperclip/gpt-6-luna", billing: OPENAI_GATEWAY, cents: LUNA, card: "gpt-6-luna", precision: "lower" },
    { name: "a gateway run on Opus 5.6", model: "paperclip/claude-opus-5-6", billing: ANTHROPIC_METERED, cents: OPUS, card: "claude-opus-5-6", precision: "upper" },
    { name: "a gateway run on Sonnet 5.6", model: "paperclip/claude-sonnet-5-6", billing: ANTHROPIC_METERED, cents: SONNET, card: "claude-sonnet-5-6", precision: "upper" },
    { name: "a gateway run on Astra 6.3", model: "paperclip/gpt-6.3-astra", billing: OPENAI_GATEWAY, cents: ASTRA, card: "gpt-6.3-astra", precision: "lower" },
  ])("$name carries its list price, and its recorded cost does not move", async ({ model, billing, cents, card, precision }) => {
    const event = await finishedRun(await company(), model, billing);
    expectFigures([event], [cents]);
    if (on) expect(listPrice(event)).toMatchObject({ card, precision, cardVersion: expect.stringMatching(/\d{4}-\d{2}-\d{2}/) });
    expect(missing(event)).toBeUndefined();
    // The recorded row: exactly what it is without the figure.
    expect(event).toMatchObject({ model, provider: billing.provider, biller: billing.biller, billingType: billing.billingType,
      costCents: 0, reportedCostCents: "0.0000000", costStatus: billing.billingType === "subscription_included" ? "reported" : "unpriced",
      inputTokens: 160_000, cachedInputTokens: 900_000, outputTokens: 10_000 });
  });

  it("calls the figure exact only when no part of it was assumed", async () => {
    const c = await company();
    // The Runner sends 0 for a cache-write count that its provider left out, so a 0 proves nothing.
    const opus = await finishedRun(c, "claude-opus-5-5", ANTHROPIC_LOGIN, { ...TOKENS, cacheWriteTokens: 0 });
    // The whole run fits below OpenAI's 272,000-token long-context line, so no request can have crossed it.
    const luna = await finishedRun(c, "paperclip/gpt-6-luna", OPENAI_GATEWAY, { ...TOKENS, inputTokens: 100_000, cacheReadTokens: 100_000 });
    expectFigures([opus, luna], [48 + 18 + 20, 1 + 0.1 + 0.5 + 0.5]);
    if (on) expect([opus, luna].map(event => listPrice(event)?.precision)).toEqual(["lower", "exact"]);
  });

  it("moves neither the company's spend, nor a budget's used amount, nor its hard stop", async () => {
    const c = await company();
    // One cent: any list price that leaked into spend would stop this company.
    await c.api.post(`${c.base}/budgets/policies`).send({ scopeType: "company", scopeId: c.companyId, metric: "billed_cents",
      windowKind: "lifetime", amount: 1, warnPercent: 80, hardStopEnabled: true, notifyEnabled: true, isActive: true,
      unpricedUsagePolicy: "allow" }).expect(200);
    const login = await finishedRun(c, "claude-opus-5-5", ANTHROPIC_LOGIN);
    const gateway = await finishedRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED);
    expectFigures([login, gateway], [OPUS, OPUS]);
    const state = async () => {
      await flushBudgetEvaluationWorkPage(pg.db, { companyId: c.companyId });
      const summary = (await c.api.get(`${c.base}/costs/summary`).expect(200)).body;
      const overview = (await c.api.get(`${c.base}/budgets/overview`).expect(200)).body;
      return { spend: summary.spendCents, unpriced: summary.unpricedEventCount, used: overview.policies[0].observedAmount,
        incidents: overview.activeIncidents.length, block: await budgetService(pg.db).getInvocationBlock(c.companyId, c.agentId) };
    };
    expect(await state()).toEqual({ spend: 0, unpriced: 1, used: 0, incidents: 0, block: null });

    // The same budget does stop on money: a metered API run on the plain model name is spend, as before.
    const metered = await finishedRun(c, "claude-opus-5-5", ANTHROPIC_METERED);
    expect(metered).toMatchObject({ costCents: OPUS, costStatus: "estimated" });
    expect(await state()).toMatchObject({ spend: OPUS, used: OPUS, block: { scopeType: "company", reason: expect.stringMatching(/budget/i) } });
  });

  it.each([
    { name: "a model with no card behind a gateway", model: "paperclip/some-new-model", reason: /no list-price card.*some-new-model/i },
    { name: "a new model of a known family", model: "paperclip/claude-opus-9", reason: /no list-price card.*claude-opus-9/i },
  ])("keeps $name unknown, with a reason and never 0", async ({ model, reason }) => {
    const event = await finishedRun(await company(), model, ANTHROPIC_METERED);
    expectReason(event, reason);
  });

  it.each([
    { name: "cache reads", model: "paperclip/gpt-6-luna", billing: OPENAI_GATEWAY, tokens: { inputTokens: 100_000, cacheWriteTokens: 40_000, outputTokens: 10_000 } },
    { name: "cache writes", model: "paperclip/claude-opus-5-5", billing: ANTHROPIC_METERED, tokens: { inputTokens: 100_000, cacheReadTokens: 900_000, outputTokens: 10_000 } },
    { name: "cache reads, cache writes", model: "claude-opus-5-5", billing: ANTHROPIC_LOGIN, tokens: { inputTokens: 100_000, outputTokens: 10_000 } },
  ])("keeps a run unknown whose provider left out the $name, though the ledger counts a 0", async ({ name, model, billing, tokens }) => {
    const c = await company(), run = await startRun(c, model, billing);
    // One turn without the count is enough, whatever the others say. So is a late one.
    await run.turn(TOKENS);
    await run.turn(tokens, "turn-2");
    await run.settle();
    await run.turn(TOKENS, "turn-3");
    expect(await accountRunCost(pg.db, run.runId)).toBe(true);
    const events = await run.events();
    expect(events).toHaveLength(2);
    expect(events[0]).toMatchObject({ inputTokens: 260_000 + (tokens.cacheWriteTokens ?? 0), cachedInputTokens: 900_000 + (tokens.cacheReadTokens ?? 0), outputTokens: 20_000 });
    for (const event of events) expectReason(event, new RegExp(`does not say how many tokens were ${name}\\.`));
    // An agent that runs inside the server hands its totals to the other recorder.
    const [local] = await finishedLocalRun(c, { ...billing, model, usage: { inputTokens: tokens.inputTokens + (tokens.cacheWriteTokens ?? 0), outputTokens: tokens.outputTokens,
      ...(tokens.cacheReadTokens === undefined ? {} : { cachedInputTokens: tokens.cacheReadTokens }),
      ...(tokens.cacheWriteTokens === undefined ? {} : { cacheWriteTokens: tokens.cacheWriteTokens }) } });
    expectReason(local!, new RegExp(`does not say how many tokens were ${name}\\.`));
    // So does its result, which says what the sums left out.
    const lacking = name.split(", ") as NonNullable<AdapterUsageCheckpoint["unreportedUsage"]>;
    const sums = { inputTokens: 100_000 + (tokens.cacheWriteTokens ?? 0), cachedInputTokens: tokens.cacheReadTokens ?? 0, cacheWriteTokens: tokens.cacheWriteTokens ?? 0, outputTokens: 10_000 };
    const [finished] = await finishedLocalRun(c, { ...billing, model, usage: sums, unreportedUsage: lacking, complete: false },
      { ...billing, model, usage: sums, unreportedUsage: lacking, usageComplete: true });
    expectReason(finished!, new RegExp(`does not say how many tokens were ${name}\\.`));
  });

  it("keeps a run unknown whose result no longer says that a turn was lost", async () => {
    const usage = { inputTokens: 160_000, cachedInputTokens: 900_000, cacheWriteTokens: 40_000, outputTokens: 10_000 };
    // The checkpoint names the lost turn in its evidence. The result that replaces it has the sums and the note only.
    const [event] = await finishedLocalRun(await company(), { usage, complete: false, unreportedUsage: ["a turn"],
      pricingProvenance: { source: "unknown", version: "accounting-receipt/v1", evidence: NATIVE_LOST_TURN_USAGE_EVIDENCE } },
    { usage, usageComplete: true, unreportedUsage: ["a turn"] });
    expectReason(event!, /final usage/);
  });

  it("keeps late usage unknown that lacks a cache count, and does not lend it the first charge's figure", async () => {
    const run = await startRun(await company(), "paperclip/claude-opus-5-5", ANTHROPIC_METERED);
    await run.turn(TOKENS);
    await run.settle();
    await run.turn({ inputTokens: 1_000, cacheReadTokens: 0, outputTokens: 100 }, "turn-2");
    expect(await accountRunCost(pg.db, run.runId)).toBe(true);
    const [first, late] = await run.events();
    expectFigures([first!], [OPUS]);
    expect(late).toMatchObject({ inputTokens: 1_000, outputTokens: 100 });
    expectReason(late!, /does not say how many tokens were cache writes\./);
  });

  it("keeps a receipt without a complete token split unknown, with a reason and never 0", async () => {
    // The command-line adapters count cache writes as input and do not say how many there were.
    const [event] = await finishedLocalRun(await company(), { usage: { inputTokens: 160_000, cachedInputTokens: 900_000, outputTokens: 10_000 } });
    expect(event).toMatchObject({ billingType: "subscription_included", costCents: 0, costStatus: "reported" });
    expectReason(event!, /does not say.*cache writes/i);
  });

  it("gives each model of a run its own figure when the receipt splits the tokens, and none when it does not", async () => {
    const c = await company();
    const part = { inputTokens: 160_000, cachedInputTokens: 900_000, cacheWriteTokens: 40_000, outputTokens: 10_000 };
    const usage = { inputTokens: 320_000, cachedInputTokens: 1_800_000, cacheWriteTokens: 80_000, outputTokens: 20_000 };
    const usageByModel = [{ model: "claude-opus-5-5", usage: part, costUsd: 0.5 }, { model: "claude-sonnet-5-5", usage: part, costUsd: 0.25 }];
    const split = await finishedLocalRun(c, { usage, usageByModel, costUsd: 0.75 });
    expect(split.map(event => [event.model, event.costCents])).toEqual([["claude-opus-5-5", 0], ["claude-sonnet-5-5", 0]]);
    expectFigures(split, [OPUS, SONNET]);
    const [merged] = await finishedLocalRun(c, { usage, usageByModel, costUsd: null });
    expectReason(merged!, /several models/i);
  });

  it("prices a real metered API run, and a receipt that carries its cost, exactly as before", async () => {
    const c = await company();
    const metered = await finishedRun(c, "claude-opus-5-5", ANTHROPIC_METERED);
    expect(metered).toMatchObject({ costCents: OPUS, costStatus: "estimated", billingType: "metered_api",
      pricingProvenance: { source: "rate_card", version: "anthropic-standard-2026-10-12", inputCentsPerMillion: "400.0000000", cacheWriteCentsPerMillion: "800.0000000" } });
    // The new cards serve the list-price figure only; they do not reprice metered API spend.
    const newer = await finishedRun(c, "claude-opus-5-6", ANTHROPIC_METERED);
    expect(newer).toMatchObject({ costCents: 180 + 135 + 120 + 75, pricingProvenance: { version: "anthropic-opus-family-max-2026-12-03" } });
    const astra = await finishedRun(c, "gpt-6.3-astra", { ...OPENAI_LOGIN, billingType: "metered_api" });
    expect(astra).toMatchObject({ costCents: 0, costStatus: "unpriced" });
    const reported = await finishedRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED, { ...TOKENS, providerCostUsd: 0.25 });
    expect(reported).toMatchObject({ costCents: 25, costStatus: "reported", pricingProvenance: { source: "provider_reported" } });
  });

  it("keeps the figure beside a cost that was estimated or reported", async () => {
    const c = await company();
    const metered = await finishedRun(c, "claude-opus-5-5", ANTHROPIC_METERED);
    const reported = await finishedRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED, { ...TOKENS, providerCostUsd: 0.25 });
    expect([metered, reported].map(event => event.costCents)).toEqual([OPUS, 25]);
    expectFigures([metered, reported], [OPUS, OPUS]);
  });

  it("gives usage that arrives after the charge its own share of the list price", async () => {
    const run = await startRun(await company(), "paperclip/claude-opus-5-5", ANTHROPIC_METERED);
    await run.turn(TOKENS);
    await run.settle();
    for (const turnId of ["turn-2", "turn-3"]) {
      await run.turn(TOKENS, turnId);
      expect(await accountRunCost(pg.db, run.runId)).toBe(true);
    }
    const events = await run.events();
    expect(events.map(event => event.outputTokens)).toEqual([10_000, 10_000, 10_000]);
    expectFigures(events, [OPUS, OPUS, OPUS]);
    expect(events.map(event => event.costCents)).toEqual([0, 0, 0]);
  });

  /** The run ended for good and nothing closed its turn, so the charge settles without its final receipt. */
  async function chargedWithoutReceipt(model: string, billing: Billing, seen: Tokens | null) {
    const c = await company(), run = await startRun(c, model, billing);
    const usage = (runDelta: Tokens) => run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta });
    await run.send("turn.started", "turn-1");
    if (seen) await usage(seen);
    const issueId = randomUUID();
    await pg.db.insert(issues).values({ id: issueId, companyId: c.companyId, title: "Check March" });
    await pg.db.update(heartbeatRuns).set({ nativeIssueId: issueId }).where(eq(heartbeatRuns.id, run.runId));
    await pg.db.insert(nativeRunFinalizations).values({ runId: run.runId, companyId: c.companyId, issueId, phase: "terminal_failure" });
    await run.settle(new Date(Date.now() - 7 * 24 * 60 * 60 * 1000));
    expectReason((await run.events())[0]!, /final usage/);
    return { run, usage };
  }

  it("prices the first charge by the final split of its tokens", async () => {
    const { run, usage } = await chargedWithoutReceipt("claude-opus-5-5", ANTHROPIC_METERED, { ...TOKENS, inputTokens: 160_000, cacheWriteTokens: 0 });
    await usage(TOKENS);
    await run.send("turn.completed", "turn-1");
    await accountRunCost(pg.db, run.runId);
    expectFigures(await run.events(), [OPUS]);
  });

  // By hand for Opus 5.5: 48 + 32 + 18 + 22 = 120, and with 10,000 more ordinary input tokens 124.
  it.each([
    { name: "output only, each settled before the next", lost: true, settleBetween: true, inputTokens: 120_000, cents: [118, 2] },
    { name: "output only, both there before either is settled", lost: true, settleBetween: false, inputTokens: 120_000, cents: [118, 2] },
    { name: "output only, after a complete receipt", lost: false, settleBetween: false, inputTokens: 120_000, cents: [118, 2] },
    { name: "input and output, each settled before the next", lost: true, settleBetween: true, inputTokens: 130_000, cents: [114, 10] },
    { name: "input and output, both there before either is settled", lost: true, settleBetween: false, inputTokens: 130_000, cents: [114, 10] },
  ])("adds up to the run's list price when the last receipt splits the charged input otherwise and adds $name", async ({ lost, settleBetween, inputTokens, cents }) => {
    const seen: Tokens = { ...TOKENS, inputTokens: 140_000, cacheWriteTokens: 20_000 }, last: Tokens = { ...TOKENS, inputTokens, outputTokens: 11_000 };
    const model = "claude-opus-5-5";
    let run: Awaited<ReturnType<typeof startRun>>;
    if (lost) ({ run } = await chargedWithoutReceipt(model, ANTHROPIC_METERED, seen));
    else {
      run = await startRun(await company(), model, ANTHROPIC_METERED);
      await run.turn(seen);
      await run.settle();
    }
    await run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: last });
    if (settleBetween) await accountRunCost(pg.db, run.runId);
    await run.send("turn.completed", "turn-1");
    await accountRunCost(pg.db, run.runId);
    expectFigures(await run.events(), cents);
  });

  // By hand for Opus 5.5, in cents. Turn 1: 4 + 8 + 2 + 2 = 16. Turn 2 first: 56 + 16 + 18 + 20 = 110.
  const FIRST_TURN: Tokens = { inputTokens: 10_000, cacheReadTokens: 100_000, cacheWriteTokens: 10_000, outputTokens: 1_000 };
  const SECOND_TURN: Tokens = { ...TOKENS, inputTokens: 140_000, cacheWriteTokens: 20_000 };
  it.each([
    // The run: 52 + 40 + 20 + 24 = 136.
    { name: "more cache writes and more output", last: { ...SECOND_TURN, inputTokens: 120_000, cacheWriteTokens: 40_000, outputTokens: 11_000 }, cents: [16, 118, 2] },
    // 66 + 12 + 20 + 24 = 122. The ledger posts no growth of a metered run whose estimate falls, so this one is a login.
    { name: "fewer cache writes and more output", last: { ...SECOND_TURN, inputTokens: 155_000, cacheWriteTokens: 5_000, outputTokens: 11_000 }, cents: [16, 104, 2], billing: ANTHROPIC_LOGIN },
    // 48 + 56 + 20 + 22 = 146.
    { name: "more cache writes than input it added", last: { ...SECOND_TURN, inputTokens: 110_000, cacheWriteTokens: 60_000 }, cents: [16, 122, 8] },
    // 44 + 56 + 20 + 22 = 142.
    { name: "other cache writes only", last: { ...SECOND_TURN, inputTokens: 100_000, cacheWriteTokens: 60_000 }, cents: [16, 126] },
  ].flatMap((row: { name: string; last: Tokens; cents: number[]; billing?: Billing }) => [{ ...row, settleBetween: true, order: "each settled before the next" }, { ...row, settleBetween: false, order: "settled once at the end" }]))(
    "adds up to the run's list price when a later turn is corrected after its charge: $name, $order", async ({ last, cents, settleBetween, billing }) => {
      const run = await startRun(await company(), "claude-opus-5-5", billing ?? ANTHROPIC_METERED);
      await run.turn(FIRST_TURN);
      await run.settle();
      await run.turn(SECOND_TURN, "turn-2");
      expect(await accountRunCost(pg.db, run.runId)).toBe(true);
      expectFigures(await run.events(), [16, 110]);
      await run.send("usage.reported", "turn-2", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: last });
      if (settleBetween) await accountRunCost(pg.db, run.runId);
      await run.send("turn.completed", "turn-2");
      await accountRunCost(pg.db, run.runId);
      expectFigures(await run.events(), cents);
    });

  it("gives Haiku a figure only when its cache writes are known, because its card can be too high already", async () => {
    const c = await company();
    // By hand from its higher rates: $0.60 in, $0.05 read, $1.20 one-hour write, $3 out.
    const written = await finishedRun(c, "claude-haiku-5-5", ANTHROPIC_LOGIN);
    const silent = await finishedRun(c, "claude-haiku-5-5", ANTHROPIC_LOGIN, { ...TOKENS, cacheWriteTokens: 0 });
    if (on) expect(listPrice(written)).toMatchObject({ precision: "upper" });
    expectReason(silent, /too low or too high/);
  });

  // Each report replaces the one before and is charged before the next. The figures have to be what the last one gives in one
  // charge. By hand, in cents. Haiku 5.5: $0.50 in, $1 one-hour write, $2.50 out. Sol: $5, $0.50 read, $6.25 write, $30 out.
  const steps = (...rows: Array<[input: number, writes: number, reads: number, output: number]>) => rows.map(([input, writes, reads, output]): Tokens =>
    ({ inputTokens: input * 1_000, cacheWriteTokens: writes * 1_000, cacheReadTokens: reads * 1_000, outputTokens: output * 1_000 }));
  it.each([
    { name: "Haiku, and the added input has no cache writes", model: "claude-haiku-5-5", reports: steps([20, 20, 0, 4], [40, 20, 0, 4]), cents: [4, 1], kind: "upper" },
    { name: "Haiku, and the latest charge loses its cache writes", model: "claude-haiku-5-5", reports: steps([20, 20, 0, 4], [40, 30, 0, 8], [50, 20, 0, 12]), cents: [4, 2.5, 1], kind: "upper" },
    { name: "Haiku, and the cache writes come with the second report", model: "claude-haiku-5-5", reports: steps([40, 0, 0, 4], [40, 20, 0, 4]), cents: [3, 2], kind: "upper" },
    { name: "Opus, and the cache writes come with the second report", model: "claude-opus-5-5", reports: steps([40, 0, 0, 4], [40, 20, 0, 4]), cents: [24, 16], kind: "upper" },
    { name: "Opus, and only output is added", model: "claude-opus-5-5", reports: steps([40, 0, 0, 4], [40, 0, 0, 5]), cents: [24, 2], kind: "lower" },
    { name: "Sol, over the long-context line together", model: "gpt-5.6-sol", reports: steps([90, 10, 100, 1], [180, 20, 100, 2]), cents: [59.25, 54.25], kind: "lower" },
    { name: "Sol, over the line at first, and only output is added", model: "gpt-5.6-sol", reports: steps([180, 20, 100, 2], [180, 20, 100, 3]), cents: [113.5, 3], kind: "lower" },
    { name: "Sol, below the line together", model: "gpt-5.6-sol", reports: steps([90, 10, 100, 1], [140, 20, 100, 2]), cents: [59.25, 34.25], kind: "exact" },
  ])("gives a run that is charged in steps what its last report gives in one charge: $name", async ({ model, reports, cents, kind }) => {
    const c = await company(), billing = model.startsWith("gpt") ? OPENAI_LOGIN : ANTHROPIC_LOGIN;
    const run = await startRun(c, model, billing);
    const report = async (tokens: Tokens) => {
      await run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: tokens });
      await run.send("turn.completed", "turn-1");
    };
    await run.turn(reports[0]!);
    await run.settle();
    for (const tokens of reports.slice(1)) { await report(tokens); expect(await accountRunCost(pg.db, run.runId)).toBe(true); }
    const events = await run.events(), whole = await finishedRun(c, model, billing, reports.at(-1)!);
    expectFigures(events, cents);
    expectFigures([whole], [cents.reduce((sum, value) => sum + value, 0)]);
    if (on) expect([whole, ...events].map(event => listPrice(event)?.precision)).toEqual([whole, ...events].map(() => kind));
  });

  it("keeps the figure that Haiku has when a later report has no cache writes, and gives what that one adds none", async () => {
    const run = await startRun(await company(), "claude-haiku-5-5", ANTHROPIC_LOGIN), [first, second] = steps([20, 20, 0, 4], [40, 0, 0, 8]);
    await run.turn(first!);
    await run.settle();
    await run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: second });
    await run.send("turn.completed", "turn-1");
    expect(await accountRunCost(pg.db, run.runId)).toBe(true);
    const events = await run.events();
    expect(events).toHaveLength(2);
    expectFigures([events[0]!], [4]);
    expectReason(events[1]!, /too low or too high/);
  });

  it.each([{ added: 100, kind: "lower" }, { added: 40, kind: "exact" }])("calls no figure of a run exact once late usage from another run brings it over the long-context line: $added,000 more", async ({ added, kind }) => {
    const c = await company(), model = "gpt-5.6-sol", [own, late] = steps([90, 10, 100, 1], [added - 10, 10, 0, 1]);
    const first = await startRun(c, model, OPENAI_LOGIN);
    await first.turn(own!);
    await first.settle();
    const second = await startRun(c, model, OPENAI_LOGIN, { id: first.sessionId });
    await second.send("usage.reported", "turn-1", { runDeltaAvailable: false, runDeltaBasis: "run", runDelta: late,
      reconciliation: { reason: "accounting_reconciliation_required", priorOrigin: { runId: first.runId, normalizedSessionId: first.sessionId } } });
    expect(await accountRunCost(pg.db, first.runId)).toBe(true);
    const read = async () => { const events = await first.events(); if (on) expect(events.map(event => listPrice(event)?.precision)).toEqual([kind, kind]); return events; };
    expectFigures(await read(), [59.25, (added - 10) / 2 + 6.25 + 3]);
    // The run's own source says once more what it said before.
    await first.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: own });
    await first.send("turn.completed", "turn-1");
    await accountRunCost(pg.db, first.runId);
    await read();
    // That adds nothing, so nothing is left open.
    if (on) expect((await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId)))[0]!.costAccountingPending).toBe(false);
  });

  it("divides by the newest report, also when an older one is charged after it came", async () => {
    // The order in which waiting receipts are charged is not the order they came in, so one round could miss it.
    for (let round = 0; round < 6; round++) {
      const c = await company(), model = "claude-opus-5-5", [own, older, newest, late] = steps([20, 0, 0, 1], [60, 40, 0, 1], [80, 20, 0, 1], [10, 10, 0, 1]);
      const run = await startRun(c, model, ANTHROPIC_LOGIN);
      const report = (from: typeof run, turnId: string, payload: object) => from.send("usage.reported", turnId, { runDeltaBasis: "run", ...payload });
      await run.turn(own!);
      await run.settle();
      await run.send("turn.started", "turn-2");
      for (const runDelta of [older, newest]) await report(run, "turn-2", { runDeltaAvailable: true, runDelta });
      const other = await startRun(c, model, ANTHROPIC_LOGIN, { id: run.sessionId });
      await report(other, "turn-1", { runDeltaAvailable: false, runDelta: late,
        reconciliation: { reason: "accounting_reconciliation_required", priorOrigin: { runId: run.runId, normalizedSessionId: run.sessionId } } });
      for (let i = 0; i < 4; i++) await accountRunCost(pg.db, run.runId);
      const events = await run.events();
      expect(events.map(event => event.inputTokens)).toEqual([20_000, 20_000, 100_000]);
      // 8 + 2, the late usage with 4 + 8 + 2, and 32 + 16 + 2.
      expectFigures(events, [10, 14, 50]);
    }
  });

  /** Another run of the session reports usage of this one. */
  async function lateFrom(c: Company, owner: Awaited<ReturnType<typeof startRun>>, model: string, billing: Billing, runDelta: Tokens) {
    const other = await startRun(c, model, billing, { id: owner.sessionId });
    await other.send("usage.reported", "turn-1", { runDeltaAvailable: false, runDeltaBasis: "run", runDelta,
      reconciliation: { reason: "accounting_reconciliation_required", priorOrigin: { runId: owner.runId, normalizedSessionId: owner.sessionId } } });
  }

  it("misses the cache writes of a turn that only read from the cache too", async () => {
    const event = await finishedRun(await company(), "gpt-6-luna", OPENAI_LOGIN, { inputTokens: 0, cacheReadTokens: 20_000, outputTokens: 0 });
    expectReason(event, /does not say how many tokens were cache writes\./);
  });

  it("notes that nothing is missing only for a run that started under the switch, whoever wrote its receipt", async () => {
    // An adapter from outside can say this about its run too.
    const [event] = await finishedLocalRun(await company(), { billingType: "fixed", costUsd: 0, costStatus: "reported", usage: { inputTokens: 0, outputTokens: 0 },
      pricingProvenance: { source: "operator", version: "calls-no-model/v1", evidence: "It says so." } });
    expect(event!.pricingProvenance).toMatchObject({ source: "operator", version: "calls-no-model/v1" });
    expect(Object.hasOwn(event!.pricingProvenance!, "listPriceNotNeeded")).toBe(on);
  });

  it("keeps a corrected split when the report after it has no figure, in whatever order they are charged", async () => {
    // By hand for Opus 5.5: 10 and 30 written and 4 out are 4 + 24 + 8 = 36, and 4 more out are 8.
    for (let round = 0; round < 8; round++) {
      const c = await company(), model = "claude-opus-5-5", [own, grown, corrected, last, late] = steps([20, 20, 0, 4], [20, 20, 0, 8], [10, 30, 0, 8], [10, 30, 0, 12], [10, 10, 0, 1]);
      const run = await startRun(c, model, ANTHROPIC_LOGIN);
      await run.turn(own!);
      await run.settle();
      const { cacheReadTokens: _left, ...lacking } = last!;
      for (const runDelta of [grown, corrected, lacking]) await run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta });
      await lateFrom(c, run, model, ANTHROPIC_LOGIN, late!);
      for (let i = 0; i < 5; i++) await accountRunCost(pg.db, run.runId);
      const events = await run.events(), byOther = events.filter(event => event.outputTokens === 1_000), byOwn = events.filter(event => event.outputTokens !== 1_000);
      expectFigures(byOther, [14]);
      expect(byOwn.reduce((sum, event) => sum + event.outputTokens, 0)).toBe(12_000);
      // The ledger can charge what the last report added alone, or with what the others added. That part has no figure.
      expectFigures(byOwn.slice(0, -1), byOwn.length === 3 ? [36, 8] : [36]);
      expectReason(byOwn.at(-1)!, /cache reads/);
    }
  });

  // With the switch off the ledger misses what the run itself adds, as today.
  it.runIf(on).each([
    { name: "a login", billing: OPENAI_LOGIN, cost: [0, 0, 0] }, { name: "a gateway run without a price", billing: OPENAI_GATEWAY, cost: [0, 0, 0] },
    // As spend, at $4 in, $0.40 read, $5 write and $20 out: 36 + 4 + 5 + 2, 12 + 5 + 2 and 16 + 2.
    { name: "a priced run", billing: { ...OPENAI_LOGIN, billingType: "metered_api" as const }, cost: [47, 19, 18] },
  ])("counts what a run reports after late usage of the same size from another run: $name", async ({ billing, cost }) => {
    const c = await company(), model = "gpt-5.6-sol", [own, late, grown] = steps([90, 10, 100, 1], [30, 10, 0, 1], [130, 10, 100, 2]);
    const run = await startRun(c, model, billing);
    await run.turn(own!);
    await run.settle();
    await lateFrom(c, run, model, billing, late!);
    expect(await accountRunCost(pg.db, run.runId)).toBe(true);
    await run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: grown });
    await run.send("turn.completed", "turn-1");
    await accountRunCost(pg.db, run.runId);
    const events = await run.events();
    expect(events.map(event => [event.inputTokens, event.costCents])).toEqual([[100_000, cost[0]], [40_000, cost[1]], [40_000, cost[2]]]);
    expectFigures(events, [59.25, 24.25, 23]);
    // 280,000 prompt tokens together.
    expect(events.map(event => listPrice(event)?.precision)).toEqual(["lower", "lower", "lower"]);
  });

  // Late usage of another run changes three things in a run's totals: tokens, money, and the status "unpriced". What the run
  // reports itself has none of them, so its own change must not hide behind them, and the same report again must not count as one.
  const METERED_OPENAI: Billing = { ...OPENAI_LOGIN, billingType: "metered_api" };
  it.runIf(on).each([
    { name: "sends the same again, priced by our rate card", own: undefined, late: undefined, next: undefined, open: false, cost: 66 },
    { name: "sends the same again, with the provider's price", own: 0.5, late: 0.2, next: 0.5, open: false, cost: 70 },
    { name: "gets a higher price of its own, by as much as the late usage cost", own: 0.5, late: 0.2, next: 0.7, open: true, cost: 70 },
    { name: "gets another price of its own", own: 0.5, late: 0.2, next: 0.71, open: true, cost: 70 },
    { name: "sends the same again, and the late usage had no price", model: "gpt-6.3-astra", own: 0.5, late: undefined, next: 0.5, open: false, cost: 50 },
    { name: "takes its price back, and the late usage had none", model: "gpt-6.3-astra", own: 0.5, late: undefined, next: undefined, open: true, cost: 50 },
    { name: "gets its first price, as high as the late usage's", model: "gpt-6.3-astra", own: undefined, late: 0.2, next: 0.2, open: true, cost: 20 },
  ])("compares a run's report with what the run itself reported: it $name", async ({ model = "gpt-5.6-sol", own, late, next, open, cost }) => {
    const c = await company(), [first, other] = steps([90, 10, 100, 1], [30, 10, 0, 1]);
    const priced = (tokens: Tokens, providerCostUsd: number | undefined): Tokens => ({ ...tokens, ...(providerCostUsd === undefined ? {} : { providerCostUsd }) });
    const run = await startRun(c, model, METERED_OPENAI);
    await run.turn(priced(first!, own));
    await run.settle();
    await lateFrom(c, run, model, METERED_OPENAI, priced(other!, late));
    expect(await accountRunCost(pg.db, run.runId)).toBe(true);
    await run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: priced(first!, next) });
    await run.send("turn.completed", "turn-1");
    for (let i = 0; i < 4; i++) await accountRunCost(pg.db, run.runId);
    const events = await run.events(), [row] = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
    expect(events).toHaveLength(2);
    expect(events.reduce((sum, event) => sum + event.costCents, 0)).toBeCloseTo(cost, 6);
    // Open: a person sees it. Nothing here may be wrong and closed.
    expect(row!.costAccountingPending).toBe(open);
  });

  it("gives the first charge no figure from a report that the ledger contradicts, in whatever order they are charged", async () => {
    // The first two reports leave out the cache writes. The third has them, and less input than the second one. Which of the
    // two that wait is charged first is chance, so one round could miss it.
    for (const wait of [false, ...Array.from({ length: 12 }, () => true)]) {
      const c = await company(), model = "gpt-5.6-sol", [own, more, less] = steps([30, 0, 0, 1], [90, 0, 0, 2], [40, 40, 0, 2]);
      const lacking = ({ cacheWriteTokens: _left, ...tokens }: Tokens): Tokens => tokens;
      const run = await startRun(c, model, OPENAI_LOGIN), report = (runDelta: Tokens) => run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta });
      await run.turn(lacking(own!));
      await run.settle();
      await report(lacking(more!));
      if (!wait) await accountRunCost(pg.db, run.runId);
      await report(less!);
      await lateFrom(c, run, model, OPENAI_LOGIN, steps([10, 0, 0, 3])[0]!);
      for (let i = 0; i < 6; i++) await accountRunCost(pg.db, run.runId);
      const events = (await run.events()).filter(event => event.outputTokens !== 3_000);
      expect(events).toHaveLength(2);
      // The first charge has a figure only if the report that gives one is charged.
      if (events[1]!.inputTokens === 60_000) for (const event of events) expectReason(event, /does not say how many tokens were cache writes\./);
      else if (on) expect(events.map(event => listPrice(event)?.precision)).toEqual(["exact", "exact"]);
    }
  });

  it("gives a run that was charged without its receipt no figure from a complete one that counts less", async () => {
    const [seen, less] = steps([20, 20, 0, 4], [15, 20, 0, 4]);
    const { run } = await chargedWithoutReceipt("claude-opus-5-5", ANTHROPIC_LOGIN, seen!);
    await run.send("usage.reported", "turn-1", { runDeltaAvailable: true, runDeltaBasis: "run", runDelta: less });
    await run.send("turn.completed", "turn-1");
    for (let i = 0; i < 3; i++) await accountRunCost(pg.db, run.runId);
    const events = await run.events();
    expect(events).toHaveLength(1);
    expectReason(events[0]!, /final usage/);
  });

  it("prices GPT-5.6 Sol at its list price of today, and a metered run of it as before", async () => {
    const c = await company();
    // 120,000 at $5, 900,000 at $0.50, 40,000 at $6.25 and 10,000 at $30: 60 + 45 + 25 + 30. As spend: 48 + 36 + 20 + 20.
    const metered = await finishedRun(c, "gpt-5.6-sol", { ...OPENAI_LOGIN, billingType: "metered_api" });
    expect(metered).toMatchObject({ costCents: 124, costStatus: "estimated" });
    expectFigures([metered], [160]);
  });

  it("gives no figure when the last receipt closes a turn whose usage was lost", async () => {
    const { run } = await chargedWithoutReceipt("claude-opus-5-5", ANTHROPIC_METERED, null);
    await run.send("session.resumed", "turn-1");
    await run.send("turn.completed", "turn-1");
    await accountRunCost(pg.db, run.runId);
    const events = await run.events();
    expect(events).toHaveLength(1);
    expectReason(events[0]!, /final usage/);
  });

  it.each([
    { name: "a priced run, each report settled before the next", model: "claude-opus-5-5", billing: ANTHROPIC_METERED, cost: OPUS, settleBetween: true },
    { name: "a priced run, both reports there before either is settled", model: "claude-opus-5-5", billing: ANTHROPIC_METERED, cost: OPUS, settleBetween: false },
    { name: "a gateway run without a price, each settled before the next", model: "paperclip/claude-opus-5-5", billing: ANTHROPIC_METERED, cost: 0, settleBetween: true },
    { name: "a gateway run without a price, both there before either is settled", model: "paperclip/claude-opus-5-5", billing: ANTHROPIC_METERED, cost: 0, settleBetween: false },
    { name: "a login, each settled before the next", model: "claude-opus-5-5", billing: ANTHROPIC_LOGIN, cost: 0, settleBetween: true },
    { name: "a login, both there before either is settled", model: "claude-opus-5-5", billing: ANTHROPIC_LOGIN, cost: 0, settleBetween: false },
  ])("counts every token once when a run's receipt is lost, then grows, then arrives whole: $name", async ({ model, billing, cost, settleBetween }) => {
    const twice: Tokens = { inputTokens: 240_000, cacheReadTokens: 1_800_000, cacheWriteTokens: 80_000, outputTokens: 20_000 };
    const { run, usage } = await chargedWithoutReceipt(model, billing, TOKENS);
    await usage(twice);
    if (settleBetween) expect(await accountRunCost(pg.db, run.runId)).toBe(true);
    await run.send("turn.completed", "turn-1");
    // Without a price of its own, the turn's end changes no money and leaves nothing to settle.
    expect(await accountRunCost(pg.db, run.runId)).toBe(cost > 0 || !settleBetween);
    const events = await run.events();
    expect(events.map(event => [event.inputTokens, event.outputTokens, event.costCents])).toEqual([[160_000, 10_000, cost], [160_000, 10_000, cost]]);
    expectFigures(events, [OPUS, OPUS]);
  });

  // Only while the switch is on can a mark have changed a run's billing.
  it.runIf(on).each([
    { name: "metered run, reported by a marked run", owner: ANTHROPIC_METERED, ownerMarked: false, next: ANTHROPIC_LOGIN, nextMarked: true },
    { name: "marked run, reported by a metered run", owner: ANTHROPIC_LOGIN, ownerMarked: true, next: ANTHROPIC_METERED, nextMarked: false },
  ])("posts late usage of a $name, as the run it belongs to", async ({ owner, ownerMarked, next, nextMarked }) => {
    const c = await company(), model = "claude-opus-5-5";
    const first = await startRun(c, model, owner, { marked: ownerMarked });
    await first.turn(TOKENS);
    await first.settle();
    const second = await startRun(c, model, next, { id: first.sessionId, marked: nextMarked });
    await second.send("usage.reported", "turn-1", { runDeltaAvailable: false, runDeltaBasis: "run", runDelta: TOKENS,
      reconciliation: { reason: "accounting_reconciliation_required", priorOrigin: { runId: first.runId, normalizedSessionId: first.sessionId } } });
    expect(await accountRunCost(pg.db, first.runId)).toBe(true);
    const cents = owner === ANTHROPIC_METERED ? OPUS : 0;
    const events = await first.events();
    expect(events.map(event => [event.billingType, event.costCents])).toEqual([[owner.billingType, cents], [owner.billingType, cents]]);
    const [run] = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(run).toMatchObject({ costAccountingPending: false, accountingLastError: null });
  });

  // The Runner did not name the owner, so the last finished run is a guess. It can be right only where all runs that the
  // usage could belong to were marked alike: M is a run while the gateway was marked, U one while it was not. P was marked
  // first, and a restart with the switch off prepared it again without the mark.
  it.runIf(on).each([
    { runs: "U M U", posted: false }, { runs: "M U M", posted: false }, { runs: "U M M", posted: false }, { runs: "M U U", posted: false },
    { runs: "M U U", posted: false, clock: "ahead" }, { runs: "P U U", posted: false }, { runs: "U U P", posted: false },
    { runs: "P P P", posted: false }, { runs: "M M M", posted: true }, { runs: "U U U", posted: true },
  ])("posts late usage with a guessed owner only if every run of the session was marked alike: $runs, first clock $clock", async ({ runs, posted, clock }) => {
    const c = await company(), model = "claude-opus-5-5";
    const marks = runs.split(" "), session = randomUUID();
    const start = (mark: string) => startRun(c, model, mark === "U" ? ANTHROPIC_METERED : ANTHROPIC_LOGIN, { id: session, marked: mark === "P" ? "partly" : mark === "M" });
    let guessed!: Awaited<ReturnType<typeof startRun>>;
    for (const mark of marks.slice(0, 2)) {
      guessed = await start(mark);
      await guessed.turn(TOKENS);
      await guessed.settle();
    }
    const before = await guessed.events();
    // The server that started the first run had a clock an hour ahead.
    if (clock === "ahead") await pg.db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() + 3_600_000) })
      .where(and(eq(heartbeatRuns.nativeSessionId, session), ne(heartbeatRuns.id, guessed.runId)));
    const reporter = await start(marks[2]!);
    await reporter.send("usage.reported", "turn-1", { runDeltaAvailable: false, runDeltaBasis: "run", runDelta: TOKENS,
      reconciliation: { reason: "accounting_reconciliation_required", priorOrigin: null } });
    // Usage that waits for a person is saved as tried before anything settles it. Every version of the server passes over it.
    const { usageJson: saved } = (await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, guessed.runId)))[0]!;
    expect(saved!.accountingLateReceiptAttemptedId === saved!.accountingLateReceiptId).toBe(!posted);
    await createCostAccountingReconciler(pg.db)();
    expect(await guessed.events()).toHaveLength(posted ? 2 : 1);
    await accountRunCost(pg.db, guessed.runId);
    const after = await guessed.events();
    expect(after).toHaveLength(posted ? 2 : 1);
    expect(after[0]).toEqual(before[0]);
    const [run] = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, guessed.runId));
    expect(run).toMatchObject(posted ? { costAccountingPending: false, accountingLastError: null }
      : { costAccountingPending: true, accountingLastError: "late_usage_requires_reconciliation" });
  });

  it.runIf(on)("remembers what a run's usage lacked when late usage of an unknown owner comes before its charge", async () => {
    const c = await company(), model = "claude-opus-5-5", id = randomUUID();
    const first = await startRun(c, model, ANTHROPIC_LOGIN, { id, marked: true });
    await first.turn(TOKENS);
    await first.settle();
    const second = await startRun(c, model, ANTHROPIC_METERED, { id });
    await second.turn({ inputTokens: 1_000, cacheReadTokens: 0, outputTokens: 100 });
    // It has ended, and nothing has settled it yet.
    await pg.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, second.runId));
    const third = await startRun(c, model, ANTHROPIC_METERED, { id });
    await third.send("usage.reported", "turn-1", { runDeltaAvailable: false, runDeltaBasis: "run", runDelta: TOKENS,
      reconciliation: { reason: "accounting_reconciliation_required", priorOrigin: null } });
    await createCostAccountingReconciler(pg.db)();
    const events = await second.events();
    expect(events).toHaveLength(1);
    expectReason(events[0]!, /does not say how many tokens were cache writes\./);
  });

  it("keeps the figure when a person corrects the charge", async () => {
    const c = await company();
    const event = await finishedRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED);
    expectFigures([event], [OPUS]);
    await c.api.post(`${c.base}/accounting/events/${event.id}/adjustments`).send({ idempotencyKey: randomUUID(), expectedCents: "0",
      correctedCents: "7", reason: "Checked against the bill", pricing: { source: "operator", listPrice: { amountCents: "1" } } })
      .expect(response => { if (response.status >= 300) throw new Error(`${response.status} ${JSON.stringify(response.body)}`); });
    const [corrected] = await pg.db.select().from(costEvents).where(eq(costEvents.id, event.id));
    expect(corrected).toMatchObject({ costCents: 7, pricingProvenance: { source: "operator" } });
    expectFigures([corrected!], [OPUS]);
    // The record of the correction is about money. It carries no list price, on or off.
    expect(JSON.stringify(await pg.db.select().from(costAdjustments).where(eq(costAdjustments.costEventId, event.id)))).not.toContain("listPrice");
  });

  it("reads it by day, provider, model and agent, and says how many figures are too low, too high or missing", async () => {
    const c = await company(), other = await company();
    await finishedRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED);
    await finishedRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED, { ...TOKENS, cacheWriteTokens: 0 });
    await finishedLocalRun(c, { ...ANTHROPIC_METERED, model: "paperclip/claude-opus-5-5", usage: { inputTokens: 10, cachedInputTokens: 0, outputTokens: 5 } });
    await finishedRun(c, "paperclip/some-new-model", ANTHROPIC_METERED);
    // A row of its own for each kind of figure: only upper, only lower, only exact.
    await finishedRun(c, "paperclip/claude-sonnet-5-5", ANTHROPIC_METERED);
    await finishedRun(c, "paperclip/gpt-6.3-astra", OPENAI_GATEWAY);
    await finishedRun(c, "paperclip/gpt-6-luna", OPENAI_GATEWAY, { ...TOKENS, inputTokens: 100_000, cacheReadTokens: 100_000 });
    // An agent cannot hand in a list price of its own with a cost event.
    await c.api.post(`${c.base}/cost-events`).send({ agentId: c.agentId, provider: "openai", billingType: "metered_api", model: "gpt-6-luna",
      inputTokens: 1, outputTokens: 1, costCents: 3, occurredAt: new Date().toISOString(),
      pricingProvenance: { source: "operator", listPrice: { amountCents: "999" } } }).expect(201);
    if (!on) {
      // Nothing answers there: the same reply as a path that does not exist.
      const [answer, nowhere] = [await c.api.get(`${c.base}/costs/list-price`), await c.api.get(`${c.base}/costs/no-such-report`)];
      expect([answer.status, answer.text.replace("list-price", "")]).toEqual([404, nowhere.text.replace("no-such-report", "")]);
      return;
    }
    const day = new Date().toISOString().slice(0, 10), NONE = { eventCount: 0, cents: 0, centsExact: "0.0000000" };
    const rows = (await c.api.get(`${c.base}/costs/list-price`).expect(200)).body as Array<Record<string, unknown>>;
    expect(rows).toHaveLength(6);
    const row = (model: string) => rows.find(item => item.model === model);
    expect(row("paperclip/claude-opus-5-5")).toEqual({ day, provider: "anthropic", model: "paperclip/claude-opus-5-5", agentId: c.agentId,
      eventCount: 3, inputTokens: 280_010, cachedInputTokens: 1_800_000, outputTokens: 20_005,
      costCents: 0, costCentsExact: "0.0000000", unpricedEventCount: 3,
      listPriceCents: OPUS + 86, listPriceCentsExact: "204.0000000", listPriceParts: { exact: NONE, lower: { eventCount: 1, cents: 86, centsExact: "86.0000000" },
        upper: { eventCount: 1, cents: OPUS, centsExact: "118.0000000" } }, withoutListPriceEventCount: 1, noPaidCallEventCount: 0 });
    expect(["claude-sonnet-5-5", "gpt-6.3-astra", "gpt-6-luna"].map(model => row(`paperclip/${model}`)?.listPriceParts)).toMatchObject([
      { exact: NONE, lower: NONE, upper: { eventCount: 1, cents: SONNET } }, { exact: NONE, lower: { eventCount: 1, cents: ASTRA }, upper: NONE },
      { exact: { eventCount: 1, cents: 2.1 }, lower: NONE, upper: NONE }]);
    expect(row("paperclip/some-new-model")).toMatchObject({ eventCount: 1, listPriceCents: null, listPriceCentsExact: null, withoutListPriceEventCount: 1 });
    expect(row("gpt-6-luna")).toMatchObject({ eventCount: 1, costCents: 3, listPriceCents: null, withoutListPriceEventCount: 1 });
    // The same permission as the by-provider report.
    for (const report of ["by-provider", "list-price"])
      expect((await other.api.get(`${c.base}/costs/${report}`)).status, report).toBe(403);
    expect((await c.api.get(`${c.base}/costs/list-price?from=2020-01-01&to=2020-01-02`).expect(200)).body).toEqual([]);
  });

  // Turns the switch itself, so it runs once.
  it.runIf(on)("covers only a run that starts and ends while the switch is on, and hides what it saved once it is off", async () => {
    const c = await company();
    await setWorkCosting(false);
    const early = await startRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED);
    await early.turn(TOKENS);
    await setWorkCosting(true);
    await early.settle();
    const covered = await finishedRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED);
    expect(Number(listPrice(covered)?.amountCents)).toBe(OPUS);
    const late = await startRun(c, "paperclip/claude-opus-5-5", ANTHROPIC_METERED);
    await late.turn(TOKENS);
    await setWorkCosting(false);
    try {
      await late.settle();
      expect(JSON.stringify([...await early.events(), ...await late.events()])).not.toContain("listPrice");
      // The covered run keeps its saved figure, and no cost read returns it.
      await c.api.post(`${c.base}/accounting/events/${covered.id}/adjustments`).send({ idempotencyKey: randomUUID(), expectedCents: "0",
        correctedCents: "7", reason: "Checked against the bill", pricing: { source: "operator" } }).expect(201);
      expect((await c.api.get(`${c.base}/costs/list-price`)).status).toBe(404);
      for (const path of ["costs/summary", "costs/by-provider", "costs/by-biller", "costs/by-agent", "costs/by-agent-model", "costs/by-user",
        "costs/by-project", "costs/data-quality", "costs/subscriptions", "budgets/overview", `accounting/events/${covered.id}/adjustments`]) {
        const read = await c.api.get(`${c.base}/${path}`).expect(200);
        expect(read.text, path).not.toContain("listPrice");
      }
      const inspected = await readCustomerSuccessResource(pg.db, {} as never, { operation: "list", resource: "costs", companyId: c.companyId } as never);
      expect(JSON.stringify(inspected)).toContain(covered.id);
      expect(JSON.stringify(inspected)).not.toContain("listPrice");
    } finally { await setWorkCosting(true); }
  });

  // Turns the switch itself, so it runs once.
  it.runIf(on)("lets only an instance admin turn the switch, and the server sets its time", async () => {
    const { actor } = await seedCompanyWithBoardAccess(pg.db, "Owner");
    const patch = (who: object, body: object) => request(routeApp(pg.db, { ...actor, ...who }, instanceSettingsRoutes))
      .patch("/api/instance/settings/experimental").send(body);
    await patch({}, { enableWorkCosting: false }).expect(403);
    await patch({ source: "cloud_tenant", canManageExperimentalSettings: true }, { enableWorkCosting: false }).expect(403);
    const { body } = await patch({ isInstanceAdmin: true }, { workCostingEnabledAt: "2020-01-01T00:00:00.000Z" }).expect(200);
    expect(body).toMatchObject({ enableWorkCosting: true, workCostingEnabledAt: expect.not.stringContaining("2020") });
  });
});
