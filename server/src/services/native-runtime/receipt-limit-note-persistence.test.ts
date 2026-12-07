// Root 2c, smarty-dev#21905 (Paperclip ingest redaction drops the receipt-limit note's code on call_api).
import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { HeartbeatRunEventConflictError } from "../heartbeat-run-events.js";
import { nativeSha256 } from "./canonical.js";
import { readPersistedNativeToolReceiptLimitStop } from "./native-tool-receipt-limit.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

// provider_backend.rs::begin_receipt_limit_stop: the six-key note shape lost
// for Sweeper SMA-3324 / run 7ff549ac. Values match the rl-2c-e seq730 probe.
const stopPayload = {
  provider: "codex",
  code: "semantic_tool_turn_receipt_limit",
  operationId: "call_api",
  callId: "receipt-probe-call-314",
  message: "The active provider turn reached its durable semantic-tool receipt limit and was interrupted",
  paperclipExecuted: false,
};

function storedEvent(row: typeof heartbeatRunEvents.$inferSelect): PrpEvent {
  return row.payload!.prpEvent as unknown as PrpEvent;
}

// This is a frozen a25e2278 stored-row shape, not the current redactor's output.
// Hash the entire stored PRP envelope separately when seeding an old row.
function legacyStopPayload() {
  return {
    operationId: "call_api",
    callId: stopPayload.callId,
    data: "***REDACTED***",
    apiPayloadRedacted: true,
    apiPayloadSha256: nativeSha256(stopPayload),
  };
}

describe("receipt-limit note persistence through the real control-plane port", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb> | undefined;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-receipt-limit-note-");
    db = createDb(temporary.connectionString);
  }, 180_000);

  afterAll(async () => {
    try {
      await db?.$client.end();
    } finally {
      await temporary?.cleanup();
    }
  }, 60_000);

  async function openFixture() {
    const database = db!;
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const runId = randomUUID(), sessionId = randomUUID(), sourceInstanceId = randomUUID();
    const binding = {
      companyId, agentId, issueId, runId, sessionId, sourceInstanceId,
      controlPlaneSourceInstanceId: randomUUID(), completionContractId: randomUUID(),
      completionContractSha256: "receipt-limit-note-test-contract",
    };
    await database.insert(companies).values({
      id: companyId, name: "Receipt-limit note", issuePrefix: `RLN${companyId.slice(0, 8).toUpperCase()}`,
    });
    await database.insert(agents).values({
      id: agentId, companyId, name: "Receipt-limit worker", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
    });
    await database.insert(issues).values({
      id: issueId, companyId, title: "Persist receipt-limit stop", status: "in_progress", assigneeAgentId: agentId,
    });
    const [run] = await database.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: sourceInstanceId,
      completionContractId: binding.completionContractId, completionContractSha256: binding.completionContractSha256,
    }).returning();
    const openInput = {
      identity: { companyId, agentId, issueId, runId, sessionId },
      backendKind: "mock" as const, sourceInstanceId,
    };
    // openRun's backend descriptor starts no provider: DB, port and lookup are real.
    const port = new PaperclipControlPlanePort(database, binding);
    await port.openRun(openInput);
    const note: PrpEvent = {
      schema: "paperclip.prp.event.v1", schemaVersion: 1,
      sourceKind: "runner", sourceInstanceId, sourceEventId: `${sourceInstanceId}:1`, sourceSeq: 1,
      runId, normalizedSessionId: sessionId, turnId: "turn-receipt-limit", itemId: "item-receipt-limit",
      eventType: "harness.diagnostic", priority: 0, generation: 1,
      emittedAt: "2026-12-02T07:14:57.422Z", payload: { ...stopPayload },
    } as PrpEvent; // merge note: `generation` is not a PrpEvent field in either tree; the fork's test object is kept as written
    const rows = () => database.select().from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    )).orderBy(asc(heartbeatRunEvents.sourceSeq));
    const lookup = () => readPersistedNativeToolReceiptLimitStop(database, run!, note.turnId!);
    return { database, binding, openInput, port, note, rows, lookup };
  }

  it("FIX: retains the six-key call_api stop note and the finalizer finds it", async () => {
    const f = await openFixture();
    const inputBytes = JSON.stringify(f.note);
    expect(await f.port.appendEvent(f.note)).toEqual({
      cursor: 1, highestContiguousSourceSeq: 1, disposition: "committed",
    });
    const rows = await f.rows();
    expect(rows).toHaveLength(1);
    const event = storedEvent(rows[0]!);
    const found = await f.lookup();
    console.info("RECEIPT_LIMIT_FIX", JSON.stringify({ row: rows[0], found }));
    expect(rows[0]!.sourcePayloadSha256).toBe(nativeSha256(event));
    expect(event.payload.code).toBe("semantic_tool_turn_receipt_limit");
    expect(event.payload).toEqual(stopPayload);
    expect(found).toBe(true);
    expect(await f.port.appendEvent(f.note)).toEqual({
      cursor: 1, highestContiguousSourceSeq: 1, disposition: "duplicate",
    });
    expect(await f.rows()).toEqual(rows);
    expect(JSON.stringify(f.note)).toBe(inputBytes);
  });

  it("KEEP: redacts a note with extra data and a call_api payload event", async () => {
    const f = await openFixture();
    const extraPayload = { ...stopPayload, data: "private-extra-note-fixture" };
    const extraNote = { ...f.note, payload: extraPayload };
    // Real PRP dynamicToolCall wire shape used by the port suite, with a fixture
    // API result body. No API is called and no persistence/redactor is mocked.
    const apiResult = {
      operationId: "call_api", apiOperationId: "POST /api/companies/{companyId}/exports",
      callId: "private-export", status: 200, ok: true, data: { credentials: "private-api-body-fixture" },
    };
    const apiEvent: PrpEvent = {
      ...f.note, sourceEventId: `${f.binding.sourceInstanceId}:2`, sourceSeq: 2,
      eventType: "item.completed",
      payload: { kind: "dynamicToolCall", item: {
        type: "tool_result", id: "private-export", tool_use_id: "private-export",
        result: { success: true, contentItems: [{ type: "inputText", text: JSON.stringify(apiResult) }] },
      } },
    };
    const inputBytes = JSON.stringify([extraNote, apiEvent]);
    expect((await f.port.appendEvent(extraNote)).disposition).toBe("committed");
    expect(await f.port.appendEvent(apiEvent)).toEqual({
      cursor: 2, highestContiguousSourceSeq: 2, disposition: "committed",
    });
    const rows = await f.rows();
    expect(rows).toHaveLength(2);
    const notePayload = storedEvent(rows[0]!).payload;
    const item = storedEvent(rows[1]!).payload.item as {
      result: { contentItems: Array<{ text: string }> };
    };
    const receipt = JSON.parse(item.result.contentItems[0]!.text);
    expect(notePayload).toEqual({ ...legacyStopPayload(), apiPayloadSha256: nativeSha256(extraPayload) });
    expect(receipt).toEqual({
      operationId: apiResult.operationId, apiOperationId: apiResult.apiOperationId, callId: apiResult.callId,
      status: 200, ok: true, data: "***REDACTED***", apiPayloadRedacted: true,
      apiPayloadSha256: nativeSha256(apiResult),
    });
    expect(JSON.stringify(rows)).not.toMatch(/private-extra-note-fixture|private-api-body-fixture/);
    expect(notePayload).not.toHaveProperty("code");
    expect(notePayload).not.toHaveProperty("message");
    expect(rows.every(row => row.sourcePayloadSha256 === nativeSha256(storedEvent(row)))).toBe(true);
    expect(await f.lookup()).toBe(false);
    expect((await f.port.appendEvent(extraNote)).disposition).toBe("duplicate");
    expect((await f.port.appendEvent(apiEvent)).disposition).toBe("duplicate");
    expect(await f.rows()).toEqual(rows);
    expect(JSON.stringify([extraNote, apiEvent])).toBe(inputBytes);
    console.info("RECEIPT_LIMIT_KEEP", JSON.stringify({ rows, found: false }));
  });

  it("UPGRADE BOUNDARY (O4): rejects the same note replayed over its a25 stored hash", async () => {
    const f = await openFixture();
    const inputBytes = JSON.stringify(f.note);
    await f.port.appendEvent(f.note);
    const [current] = await f.rows();
    // Model an a25e2278 row without importing an old checkout or applying the
    // current redactor to the fixture: preserve the stored envelope and replace
    // only its payload with the explicit legacy shape, then hash THAT envelope.
    const legacyEvent = { ...storedEvent(current!), payload: legacyStopPayload() };
    await f.database.update(heartbeatRunEvents).set({
      payload: { prpEvent: legacyEvent as unknown as Record<string, unknown> },
      sourcePayloadSha256: nativeSha256(legacyEvent),
    }).where(and(eq(heartbeatRunEvents.id, current!.id), eq(heartbeatRunEvents.runId, f.binding.runId)));
    const before = await f.rows();
    expect(before).toHaveLength(1);
    expect(storedEvent(before[0]!)).toEqual(legacyEvent);
    expect(before[0]!.sourcePayloadSha256).toBe(nativeSha256(storedEvent(before[0]!)));
    expect(await f.lookup()).toBe(false);

    // Stop-checklist O4 read before the 2c swap: inspect running native runs'
    // stored harness.diagnostic call_api receipts (apiPayloadRedacted=true,
    // missing code), joined by company/run/runnerInstanceId, AND runner ACK /
    // durable outbox state. Do not carry an unacknowledged old-form note across
    // the swap. readPersistedNativeToolReceiptLimitStop cannot recover it; the
    // conflict must stay fail-closed, not silently repair or skip the old row.
    const replacement = new PaperclipControlPlanePort(f.database, f.binding);
    await replacement.openRun(f.openInput);
    let caught: unknown;
    let receipt: unknown;
    try {
      receipt = await replacement.appendEvent(f.note);
    } catch (error) {
      caught = error;
    }
    const after = await f.rows();
    const found = await f.lookup();
    console.info("RECEIPT_LIMIT_O4", JSON.stringify({
      before, after, receipt: receipt ?? null, found,
      error: caught instanceof Error ? { name: caught.name, message: caught.message } : null,
    }));
    expect(after).toEqual(before);
    expect(found).toBe(false);
    expect(JSON.stringify(f.note)).toBe(inputBytes);
    expect(caught).toBeInstanceOf(HeartbeatRunEventConflictError);
    expect(caught).toMatchObject({ name: "HeartbeatRunEventConflictError", message: "native_event_replay_conflict" });
    expect(receipt).toBeUndefined();
  });
});
