// test-budget:allow-standalone-db: fork-only never-OK guard for the events the runner's control plane hands its consumers; the owning
// suites (paperclip-control-plane-port.test.ts, native-usage-delivery.integration.test.ts) are upstream-mirrored files that fork cases do not enter.
import { randomUUID } from "node:crypto";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issues, runUsageReceipts } from "@paperclipai/db";
import type { PrpEvent } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { holdRunProtectedText, registerRunProtectedText } from "../run-protected-text.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { NativeRunCoordinatorStore } from "./native-run-coordinator-store.js";
import { createNativeUsageDelivery } from "./native-usage-delivery.js";

// The runner's control plane keeps each committed event in its journal and hands the same object to its consumers (it no longer clones
// it first). A consumer that wrote into the event would then corrupt the journal. These are the server's consumers of those events,
// driven for real on a real database with DEEP-FROZEN events (a write throws) and compared with the same run on unfrozen events:
// the stored rows must be equal. Consumers covered: the control-plane port (identity redaction on, delta, tool result, terminal,
// usage), the coordinator store, and producer-owned usage delivery. The external driver's yield into the executor reaches the port
// through appendEvent, which is the first case; the executor's other uses of a yielded event are not driven here.
const billing = { provider: "openai", biller: "openai", billingType: "metered_api" as const };

function deepFreeze<T>(value: T): T {
  if (value !== null && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const child of Object.values(value)) deepFreeze(child);
  }
  return value;
}

describe("server consumers of events the control plane hands out", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), contractId = randomUUID();
  const contractSha = "event-consumers-frozen-contract";
  const secret = "private-ledger-value-7Kq2";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("event-consumers-frozen-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Frozen events", issuePrefix: "FRZ" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Frozen worker", adapterType: "paperclip_runner", status: "running" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Frozen task", status: "in_progress", assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "frozen-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "frozen-v1", objective: "Frozen", criteria: [{ id: "objective", requirement: "Complete" }] },
      canonicalSha256: contractSha, createdByActorType: "system", createdByActorId: "test" });
  }, 120_000);
  afterAll(async () => { await temporary?.cleanup(); });

  async function openRun() {
    const identity = { companyId, agentId, issueId, runId: randomUUID(), sessionId: randomUUID() };
    const runnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: identity.runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: identity.sessionId, runnerInstanceId: runnerId,
      completionContractId: contractId, completionContractSha256: contractSha, costAccountingPending: true });
    return { identity, runnerId };
  }

  const events = (run: { identity: { runId: string; sessionId: string }; runnerId: string }): PrpEvent[] => {
    const base = (sourceSeq: number, eventType: string, payload: Record<string, unknown>, extra: Record<string, unknown> = {}) => ({
      schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: `${run.runnerId}:${sourceSeq}`, sourceInstanceId: run.runnerId, sourceSeq,
      sourceKind: "runner", runId: run.identity.runId, normalizedSessionId: run.identity.sessionId, turnId: "turn-1",
      eventType, priority: eventType === "item.delta" ? 1 : 0, emittedAt: "2026-12-17T10:00:00.000Z", payload, ...extra,
    }) as unknown as PrpEvent;
    return [
      // A delta that carries protected text, split across two chunks, with a nested update object.
      base(1, "item.delta", { itemId: "item-1", kind: "commandExecution", text: `ran with ${secret.slice(0, 12)}`, update: { delta: `ran with ${secret.slice(0, 12)}` } }, { itemId: "item-1" }),
      base(2, "item.delta", { itemId: "item-1", kind: "commandExecution", text: `${secret.slice(12)} done`, update: { delta: `${secret.slice(12)} done` } }, { itemId: "item-1" }),
      // A completed tool result with nested objects and arrays.
      base(3, "item.completed", { itemId: "item-1", kind: "dynamicToolCall", tool: "get_task_context", status: "completed",
        result: { rows: [{ id: 1, name: "é𝄞", tags: ["a", "b"] }, { id: 2, nested: { deep: [1, 2, { x: null }] } }], note: `see ${secret}` } }, { itemId: "item-1" }),
      base(4, "usage.reported", { provider: "pi_rpc", model: "frozen-model", runDeltaAvailable: true, runDeltaBasis: "run",
        runDelta: { inputTokens: 120, outputTokens: 10, providerCostUsd: 0.25 } }),
      base(5, "turn.completed", { status: "completed", providerTerminalObserved: true }),
    ];
  };

  const normalize = (value: unknown, run: { identity: { runId: string; sessionId: string }; runnerId: string }) =>
    JSON.parse(JSON.stringify(value)
      .replaceAll(run.identity.runId, "<run>").replaceAll(run.identity.sessionId, "<session>").replaceAll(run.runnerId, "<runner>")
      .replace(/\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z/g, "<time>")
      // Held output is encrypted anew at each write, and the source digest is keyed to the run.
      .replace(/"paperclipHeldOutput":\{[^{}]*\}/g, '"paperclipHeldOutput":"<held>"')
      .replace(/"paperclipSourceDigest":"[0-9a-f]{64}"/g, '"paperclipSourceDigest":"<digest>"'));

  async function storedRows(run: { identity: { runId: string; sessionId: string }; runnerId: string }) {
    const rows = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.identity.runId)).orderBy(asc(heartbeatRunEvents.seq));
    const [profile] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.identity.runId));
    return normalize({
      events: rows.map(row => ({ seq: row.seq, eventType: row.eventType, stream: row.stream, level: row.level, message: row.message, payload: row.payload,
        sourceEventId: row.sourceEventId, sourceSeq: row.sourceSeq })),
      providerResponseModel: (profile?.profile as { providerResponseModel?: unknown } | null)?.providerResponseModel ?? null,
    }, run);
  }

  async function throughPort(frozen: boolean) {
    const run = await openRun();
    const release = holdRunProtectedText(run.identity.runId);
    registerRunProtectedText(run.identity.runId, [secret]);
    const port = new PaperclipControlPlanePort(db, { ...run.identity, completionContractId: contractId, completionContractSha256: contractSha,
      sourceInstanceId: run.runnerId, controlPlaneSourceInstanceId: "frozen-control" });
    await port.openRun({ identity: run.identity, backendKind: "mock", sourceInstanceId: run.runnerId });
    for (const event of events(run)) {
      const given = frozen ? deepFreeze(event) : event;
      expect((await port.appendEvent(given)).disposition).toBe("committed");
      // The same event again, as a replay delivers it.
      expect((await port.appendEvent(given)).disposition).toBe("duplicate");
    }
    release();
    return { run, rows: await storedRows(run) };
  }

  it("persists the same rows from deep-frozen events as from unfrozen ones, with identity redaction active, through the control-plane port", async () => {
    const plain = await throughPort(false);
    const frozen = await throughPort(true);
    expect(frozen.rows).toEqual(plain.rows);
    expect(frozen.rows.events).toHaveLength(5);
    // The case is not vacuous: the redaction ran and the usage model landed.
    expect(JSON.stringify(frozen.rows)).not.toContain(secret);
    expect(JSON.stringify(frozen.rows)).toContain("***REDACTED***");
    // Both fields the redaction rebuilds, in both chunks, from frozen events as from unfrozen ones: the held text before the secret, then
    // the redaction and what follows it, in `text` and in the nested `update.delta` alike.
    const deltas = (rows: { events: Array<{ eventType: string; payload: unknown }> }) => rows.events.filter(row => row.eventType === "item.delta")
      .map(row => (row.payload as { prpEvent: { payload: { text: string; update: { delta: string } } } }).prpEvent.payload)
      .map(payload => ({ text: payload.text, delta: payload.update.delta }));
    expect(deltas(frozen.rows)).toEqual([{ text: "ran with ", delta: "ran with " }, { text: "***REDACTED*** done", delta: "***REDACTED*** done" }]);
    expect(deltas(plain.rows)).toEqual(deltas(frozen.rows));
    expect(frozen.rows.providerResponseModel).not.toBeNull();
  }, 120_000);

  async function throughStore(frozen: boolean) {
    const run = await openRun();
    const store = new NativeRunCoordinatorStore(db, { companyId, issueId, runId: run.identity.runId, agentId, normalizedSessionId: run.identity.sessionId,
      runnerSourceInstanceId: run.runnerId, completionContractId: contractId, completionContractSha256: contractSha,
      completionContractRevision: "1", completionContractCriterionIds: ["objective"] });
    for (const event of events(run)) {
      const given = frozen ? deepFreeze(event) : event;
      expect((await store.appendEvent(given)).disposition).toBe("committed");
      expect((await store.appendEvent(given)).disposition).toBe("duplicate");
    }
    return { run, rows: await storedRows(run) };
  }

  it("persists the same rows from deep-frozen events as from unfrozen ones through the coordinator store", async () => {
    const plain = await throughStore(false);
    const frozen = await throughStore(true);
    expect(frozen.rows.events).toEqual(plain.rows.events);
    expect(frozen.rows.events).toHaveLength(5);
  }, 120_000);

  async function throughUsage(frozen: boolean) {
    const run = await openRun();
    const delivery = await createNativeUsageDelivery(db, { companyId, runId: run.identity.runId, runnerInstanceId: run.runnerId,
      provider: { kind: "codex" as const, model: "frozen-model" }, billing });
    for (const event of events(run).filter(event => event.eventType === "usage.reported" || event.eventType === "turn.completed")) {
      await delivery.capture(frozen ? deepFreeze(event) : event);
    }
    const receipts = await db.select().from(runUsageReceipts).where(eq(runUsageReceipts.runId, run.identity.runId)).orderBy(asc(runUsageReceipts.sequence));
    return receipts.map(receipt => ({ sequence: receipt.sequence, complete: receipt.complete, receipt: normalize(Object.fromEntries(Object.entries(receipt.receiptJson).filter(([key]) => key !== "id" && key !== "sourceId")), run) }));
  }

  it("delivers the same usage from a deep-frozen event as from an unfrozen one", async () => {
    const plain = await throughUsage(false);
    const frozen = await throughUsage(true);
    expect(frozen).toEqual(plain);
    // Not vacuous: the usage report and the turn end each left a receipt.
    expect(frozen).toHaveLength(2);
  }, 120_000);
});
