// test-budget:allow-standalone-db: fork-only never-OK guard for the event the control plane hands every consumer of its shared callback; the owning
// suites are upstream-mirrored files that fork cases do not enter.
import { createHash, randomUUID } from "node:crypto";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { mkdtempSync, rmSync } from "node:fs";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, costEvents, createDb, heartbeatRunEvents, heartbeatRuns, issues, runUsageReceipts } from "@paperclipai/db";
import { DurablePrpControlPlane, type PrpEvent } from "../vendor/paperclip-runner/index.js";
import { canonicalJson } from "../../../packages/shared/src/portability-hash.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { connectSyntheticRunner } from "./helpers/synthetic-prp-runner.js";
import { holdRunProtectedText, registerRunProtectedText } from "../services/run-protected-text.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { appendNativeCredentialUpdate } from "../services/native-runtime/native-credential-updates.js";
import { createNativeUsageDelivery } from "../services/native-runtime/native-usage-delivery.js";
import { accountRunCost } from "../services/run-cost-accounting.js";

// The control plane hands ONE event object to its callback, and the controller's callback gives it, in turn, to the accounting consumer, the
// credential-update consumer and the run's event port; the same object is the journal's record. This drives that callback for real: a real
// plane, a real socket, a runner that sends the events, and the server's own consumers writing to a real database. The event is deep-frozen
// where the plane hands it over (a write by any consumer throws and the plane stops acknowledging), and after every consumer its text is
// compared with what it was. Then the runner reconnects with nothing acknowledged and sends everything again: the billing totals and
// the stored rows must be the ones of the first delivery, which are the ones the same events gave before the journal kept the frame.
const billing = { provider: "openai", biller: "openai", billingType: "metered_api" as const };
const secret = "private-ledger-value-7Kq2";

function deepFreeze<T>(value: T): T {
  if (value !== null && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const child of Object.values(value)) deepFreeze(child);
  }
  return value;
}

describe("the events a control plane hands its shared callback", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), contractId = randomUUID();
  const contractSha = "event-consumers-real-plane-contract";
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("event-consumers-real-plane-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Real plane events", issuePrefix: "RPE" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "running" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "real-plane-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "real-plane-v1", objective: "Real plane", criteria: [{ id: "objective", requirement: "Complete" }] },
      canonicalSha256: contractSha, createdByActorType: "system", createdByActorId: "test" });
  }, 120_000);
  afterAll(async () => { await temporary?.cleanup(); });

  it("gives the accounting, credential and port consumers one event none of them can change, and delivers the same totals when the runner sends it all again", async () => {
    const runId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: contractId, completionContractSha256: contractSha, costAccountingPending: true });
    const identity = { runnerInstanceId: runnerId, environmentLeaseId: "environment-real-plane", runId, normalizedSessionId: sessionId, turnId: "turn-1", itemId: "item-1" };
    const build = { version: "fixture", digest: `sha256:${"a".repeat(64)}` };
    const release = holdRunProtectedText(runId);
    registerRunProtectedText(runId, [secret]);
    const port = new PaperclipControlPlanePort(db, { companyId, agentId, issueId, runId, sessionId, completionContractId: contractId, completionContractSha256: contractSha,
      sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "real-plane-control" });
    await port.openRun({ identity: { companyId, agentId, issueId, runId, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
    const usage = await createNativeUsageDelivery(db, { companyId, runId, runnerInstanceId: runnerId, provider: { kind: "codex" as const, model: "real-plane-model" }, billing });

    const delivered: Array<{ seq: number; type: string; frozen: boolean; unchanged: boolean }> = [];
    const root = mkdtempSync(join(tmpdir(), "paperclip-real-plane-events-"));
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion: build.version, expectedRunnerDigest: build.digest,
      // The controller's shared callback, in its order: accounting, then credential updates, then the run's event port.
      onCommittedEvent: async (event: PrpEvent) => {
        deepFreeze(event);
        const text = canonicalJson(event);
        let unchanged = true;
        const unchangedNow = () => { unchanged &&= canonicalJson(event) === text; };
        await usage.capture(event);
        unchangedNow();
        if (event.eventType === "auth.credentials.updated") {
          await appendNativeCredentialUpdate(db, { companyId, agentId, normalizedSessionId: sessionId, runnerInstanceId: runnerId, event });
          unchangedNow();
        }
        // As the transport does, credential updates go to their consumer and not on to the run's event port.
        if (event.eventType !== "auth.credentials.updated") await port.appendEvent(event);
        unchangedNow();
        delivered.push({ seq: event.sourceSeq, type: event.eventType, frozen: Object.isFrozen(event) && Object.isFrozen(event.payload), unchanged });
      } });
    try {
      await core.start();
      const sendAll = async () => {
        const runner = await connectSyntheticRunner(core.connectUrl, core.issueBootstrapTicket(), identity, build);
        // A secret split across two deltas, in both fields the redaction rewrites.
        await runner.sendEvent(identity, 1, "item.delta", { itemId: "item-1", kind: "commandExecution", text: `ran with ${secret.slice(0, 12)}`, update: { delta: `ran with ${secret.slice(0, 12)}` } });
        await runner.sendEvent(identity, 2, "item.delta", { itemId: "item-1", kind: "commandExecution", text: `${secret.slice(12)} done`, update: { delta: `${secret.slice(12)} done` } });
        await runner.sendEvent(identity, 3, "auth.credentials.updated", { schema: "paperclip.auth.credentials.updated.v1", provider: "codex", bindingId: "harness-auth", revision: 1, detection: "credential_store" });
        await runner.sendEvent(identity, 4, "usage.reported", { provider: "codex", model: "real-plane-model", runDeltaAvailable: true, runDeltaBasis: "run",
          runDelta: { inputTokens: 120, outputTokens: 10, providerCostUsd: 0.25 } });
        await runner.sendEvent(identity, 5, "turn.completed", { status: "completed", providerTerminalObserved: true });
        runner.close();
      };
      const rows = async () => {
        const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq));
        const receipts = await db.select().from(runUsageReceipts).where(eq(runUsageReceipts.runId, runId)).orderBy(asc(runUsageReceipts.sequence));
        return { events, receipts };
      };
      const projection = (stored: Awaited<ReturnType<typeof rows>>) => ({
        credentialRows: stored.events.filter(row => row.eventType === "auth.credentials.updated").map(row => ({ stream: row.stream,
          prp: (row.payload as { prpEvent?: { payload?: unknown } }).prpEvent?.payload })),
        deltas: stored.events.filter(row => row.eventType === "item.delta").map(row => (row.payload as { prpEvent: { sourceSeq: number; payload: { text: string; update: { delta: string } } } }).prpEvent)
          .map(event => ({ seq: event.sourceSeq, text: event.payload.text, delta: event.payload.update.delta })),
        receipts: stored.receipts.map(receipt => ({ sequence: receipt.sequence, complete: receipt.complete,
          usage: (receipt.receiptJson as { receipt: { usage?: unknown; costUsd?: unknown } }).receipt.usage, costUsd: (receipt.receiptJson as { receipt: { costUsd?: unknown } }).receipt.costUsd })),
      });

      await sendAll();
      await core.flushCheckpoint();
      const first = projection(await rows());
      // Every event was delivered frozen to every consumer, and none of them changed it.
      expect(delivered.map(({ seq, type }) => [seq, type])).toEqual([[1, "item.delta"], [2, "item.delta"], [3, "auth.credentials.updated"], [4, "usage.reported"], [5, "turn.completed"]]);
      expect(delivered.every(entry => entry.frozen && entry.unchanged)).toBe(true);
      // Both reconstructed fields of both deltas, not only a marker somewhere in the rows: the first chunk keeps what precedes the held
      // secret, the second carries the redaction and what follows it, and the nested update field says the same as the text field.
      expect(first.deltas).toEqual([
        { seq: 1, text: "ran with ", delta: "ran with " },
        { seq: 2, text: "***REDACTED*** done", delta: "***REDACTED*** done" },
      ]);
      expect(JSON.stringify(first)).not.toContain(secret);
      expect(first.credentialRows).toEqual([{ stream: "system", prp: { schema: "paperclip.auth.credentials.updated.v1", provider: "codex", bindingId: "harness-auth", revision: 1, detection: "credential_store" } }]);
      expect(first.receipts.map(receipt => [receipt.sequence, receipt.complete])).toEqual([[4, false], [5, true]]);
      expect(first.receipts.at(-1)!.usage).toMatchObject({ inputTokens: 120, outputTokens: 10 });

      // The runner starts again with nothing acknowledged and sends every event again.
      const callbacksBefore = delivered.length;
      await core.stop();
      await core.start();
      await sendAll();
      await core.flushCheckpoint();
      // Each of the five was handed to the callback again.
      expect(delivered.length).toBe(2 * callbacksBefore);
      expect(delivered.every(entry => entry.frozen && entry.unchanged)).toBe(true);
      expect(projection(await rows())).toEqual(first);

      // Billing totals: the run settles once, at the cost the events carried.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      expect(await accountRunCost(db, runId)).toBe(true);
      const charges = await db.select().from(costEvents).where(and(eq(costEvents.heartbeatRunId, runId)));
      expect(charges.map(charge => ({ costCents: charge.costCents, inputTokens: charge.inputTokens, outputTokens: charge.outputTokens }))).toEqual([{ costCents: 25, inputTokens: 120, outputTokens: 10 }]);
      expect(createHash("sha256").update(canonicalJson(projection(await rows()))).digest("hex")).toHaveLength(64);
    } finally {
      release();
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }, 120_000);
});
