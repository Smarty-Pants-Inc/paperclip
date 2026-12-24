import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { validatePrpEvent, type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "./completion-contracts.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Streamed output reaches the server as item.delta events, and a bound secret value can be split across deltas.
suite("streamed output split across deltas", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), contractId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-streamed-holdback-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Stream", issuePrefix: `S${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Stream", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
      policyVersion: "stream", risk: "low", completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "stream", criteria: [] }, canonicalSha256: "stream", createdByActorType: "system", createdByActorId: "test" });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  type Step = string | { restart: true };

  /** Streams `steps` as one item's deltas through the real port, restarting it at each restart step; reads back what is stored. */
  async function stream(steps: Step[], secrets: string[], resumedRun: boolean) {
    const runId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: contractId, completionContractSha256: "stream",
      contextSnapshot: { issueId } });
    const binding = { companyId, issueId, runId, agentId, sessionId, completionContractId: contractId,
      completionContractSha256: "stream", sourceInstanceId: runnerId, controlPlaneSourceInstanceId: `stream-${runId}` };
    const openPort = async () => {
      const opened = new PaperclipControlPlanePort(db, binding, { secrets, resumedRun });
      await opened.openRun({ identity: { companyId, issueId, runId, agentId, sessionId }, backendKind: "mock", sourceInstanceId: runnerId });
      return opened;
    };
    const event = (seq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
      schema: "paperclip.prp.event.v1", sourceEventId: `${runId}:${seq}`, sourceSeq: seq, sourceInstanceId: runnerId, sourceKind: "runner",
      runId, normalizedSessionId: sessionId, turnId: "turn-1", itemId: "item-1", eventType, schemaVersion: 1, priority: 1,
      emittedAt: new Date().toISOString(), payload });
    let port = await openPort();
    let seq = 0;
    for (const step of steps) {
      if (typeof step === "string") {
        await port.appendEvent(event(++seq, "item.delta", { itemId: "item-1", kind: "commandExecution", text: step }));
      } else port = await openPort();
    }
    await port.appendEvent(event(++seq, "item.completed", { itemId: "item-1", kind: "commandExecution",
      item: { id: "item-1", type: "commandExecution", status: "completed" } }));
    const rows = (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)))
      .sort((left, right) => Number(left.seq) - Number(right.seq));
    const prp = (payload: unknown) => (payload as { prpEvent?: { payload?: Record<string, unknown> } }).prpEvent?.payload ?? {};
    const stored = rows.map((row) => {
      const payload = prp(row.payload);
      const held = Array.isArray(payload.outputTails)
        ? payload.outputTails.map(tail => String((tail as { payload?: { text?: unknown } }).payload?.text ?? "")).join("") : "";
      return held + (typeof payload.text === "string" ? payload.text : "");
    }).join("");
    const parsed = rows.every((row) => validatePrpEvent((row.payload as { prpEvent: unknown }).prpEvent).ok);
    expect(parsed).toBe(true);
    return { stored };
  }

  // A plain word at the first chunk boundary is not a resumed secret tail: though the word occurs inside the value, this
  // stream was never sent a fragment of it, and the same text in one chunk is kept.
  it("keeps a plain word at a stream chunk boundary out of a secret value", async () => {
    const secret = "sk_test_synthetic_passphrase";
    const text = "synthetic output is plain\n";
    const oneChunk = await stream([text], [secret], false);
    expect(oneChunk.stored).toBe(text);
    const split = await stream(["synthetic", " output is plain\n"], [secret], false);
    expect(split.stored).toBe(text);
  }, 60_000);

  // After a controller restart the redactor lost the held prefix of a secret. The resumed stream's tail
  // arrives in 1-character pieces and must still be masked completely, including the partial-suffix hold.
  it("keeps masking a resumed secret tail that arrives in 1-character pieces", async () => {
    const secret = "sk_test_synthetic_passphrase";
    const head = `echo ${secret.slice(0, 20)}`;
    const tail = secret.slice(20);
    const read = await stream([head, { restart: true }, ...tail.split("")], [secret], true);
    expect(read.stored).toContain("echo ");
    expect(read.stored).toContain("***REDACTED***");
    expect(read.stored).not.toContain(tail.slice(0, 4));
    expect(read.stored).not.toContain(secret);
    expect(read.stored.replaceAll("***REDACTED***", "")).toBe("echo ");
  }, 60_000);
});
