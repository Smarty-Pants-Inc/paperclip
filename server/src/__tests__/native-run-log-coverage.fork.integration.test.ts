import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import {
  closeRegisteredClients,
  createDb,
  heartbeatRunEvents,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  type Db,
} from "@paperclipai/db";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createNativeRunLogTestTables } from "./helpers/native-run-log-database.js";
import { createObjectRunLogStore } from "../services/object-run-log-store.js";
import { objectLogProvider } from "../services/heartbeat/__tests__/object-log-fixture.js";
import {
  createNativeRunLogCoverageVerifier,
  createNativeRunLogExporter,
  formatNativeRunLogEvent,
} from "../services/native-runtime/native-run-log-export.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { redactCanonicalNativeRunLogChunk } from "../services/heartbeat/run-log.js";
import type { RunLogHandle } from "../services/run-log-store.js";
import { validatePrpEvent, type PrpEvent } from "../vendor/paperclip-runner/index.js";

// Real database rows, the product's own native exporter and object run-log store,
// and a local object store. The verifier must prove every stored event matches
// its database row, not only its ids and type, with or without redaction forms.
const externalUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_NATIVE_LOG_COVERAGE_DATABASE_URL");
const support = externalUrl ? { supported: true } : await getEmbeddedPostgresTestSupport();
const TIMESTAMP = "2026-12-21T00:00:00.000Z";

describe.skipIf(!support.supported)("native run log coverage compares canonical event bytes", () => {
  const schema = `native_coverage_${randomUUID().replaceAll("-", "")}`;
  let db: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;

  beforeAll(async () => {
    database = externalUrl ? { connectionString: externalUrl, cleanup: async () => {} }
      : await startEmbeddedPostgresTestDatabase("native-log-coverage-");
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0 });
    await db.execute(sql.raw(`create schema ${schema}`));
    await db.execute(sql.raw(`set search_path=${schema}`));
    await createNativeRunLogTestTables(db);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    try {
      if (db) await db.execute(sql.raw(`drop schema ${schema} cascade`));
    } finally {
      if (database) {
        await closeRegisteredClients(database.connectionString, { scope: "database" });
        await database.cleanup();
      }
    }
  });

  type Binding = { companyId: string; agentId: string; runId: string };

  function event(binding: Binding, sourceSeq: number, payload?: Record<string, unknown>): PrpEvent {
    return {
      schema: "paperclip.prp.event.v1",
      schemaVersion: 1,
      sourceInstanceId: "fixture-source",
      sourceEventId: `source:${sourceSeq}`,
      sourceSeq,
      sourceKind: "runner",
      runId: binding.runId,
      normalizedSessionId: "fixture-session",
      eventType: "item.delta",
      priority: 2,
      emittedAt: TIMESTAMP,
      payload: payload ?? { text: `payload-${sourceSeq}` },
    };
  }

  async function persist(binding: Binding, value: PrpEvent, databaseSeq: number) {
    expect(validatePrpEvent(value).ok).toBe(true);
    await db.execute(sql`insert into heartbeat_run_events(company_id,run_id,agent_id,seq,event_type,
      payload,source_instance_id,source_event_id,source_seq,source_payload_sha256,protocol_schema_version)
      values(${binding.companyId},${binding.runId},${binding.agentId},${databaseSeq},${value.eventType},
      ${JSON.stringify({ prpEvent: value })}::jsonb,${value.sourceInstanceId},${value.sourceEventId},
      ${value.sourceSeq},${nativeSha256(value)},${value.schemaVersion})`);
  }

  function openStore(provider: ReturnType<typeof objectLogProvider>) {
    return createObjectRunLogStore({
      provider,
      keyPrefix: "run-logs",
      flushMs: 30_000,
      assertWriterAuthority: async () => undefined,
    });
  }

  async function readAll(store: ReturnType<typeof openStore>, handle: RunLogHandle) {
    let offset = 0;
    let content = "";
    for (let pageNumber = 0; pageNumber < 16; pageNumber++) {
      const page = await store.read(handle, { offset, limitBytes: 4 * 1024 * 1024 });
      content += page.content;
      if (page.nextOffset === undefined) return content;
      expect(page.nextOffset).toBeGreaterThan(offset);
      offset = page.nextOffset;
    }
    throw new Error("fixture log exceeded bounded read pages");
  }

  async function exportRun(
    values: (binding: Binding) => PrpEvent[],
    transformChunk?: (chunk: string) => string,
  ) {
    const binding: Binding = {
      companyId: randomUUID(),
      agentId: randomUUID(),
      runId: randomUUID(),
    };
    await db.execute(sql`insert into heartbeat_runs(id,company_id,agent_id,status)
      values(${binding.runId},${binding.companyId},${binding.agentId},'running')`);
    const events = values(binding);
    for (const [index, value] of events.entries()) await persist(binding, value, index + 1);
    const provider = objectLogProvider();
    const writer = openStore(provider);
    const handle = await writer.begin(binding);
    let sequence = 0;
    const receipts: Promise<number>[] = [];
    const exporter = createNativeRunLogExporter({
      db,
      companyId: binding.companyId,
      runId: binding.runId,
      afterCursor: 0,
      enqueue: async (sourceCursor, chunk) => {
        const { committed } = await writer.enqueue!(handle, {
          stream: "stdout",
          ts: TIMESTAMP,
          chunk: transformChunk ? transformChunk(chunk) : chunk,
          seq: ++sequence,
          sourceCursor,
          preservesSourceCoverage: true,
        });
        receipts.push(committed);
      },
      flush: async () => {
        await writer.flush!(handle);
        await Promise.all(receipts.splice(0));
      },
    });
    await exporter.recover();
    const summary = await writer.finalize(handle);
    const content = await readAll(openStore(provider), handle);
    return { binding, events, provider, handle, summary, content };
  }

  async function coverage(
    binding: Binding,
    content: string,
    options?: Parameters<typeof createNativeRunLogCoverageVerifier>[3],
  ) {
    try {
      const verifier = createNativeRunLogCoverageVerifier(db, binding.companyId, binding.runId, options);
      await verifier.write(Buffer.from(content));
      const through = await verifier.finish();
      return { covered: true as const, through };
    } catch (error) {
      return { covered: false as const, error: error as Error };
    }
  }

  const nameOf = (value: PrpEvent) => `sourceSeq=${value.sourceSeq} sourceEventId=${value.sourceEventId}`;

  it("controls: an unchanged exported run covers every event and the exporter bytes stay canonical", async () => {
    const run = await exportRun((binding) => [1, 2, 3].map((seq) => event(binding, seq)));
    const result = await coverage(run.binding, run.content);
    expect(result).toEqual({ covered: true, through: 3 });

    const durable = (await db
      .select({ seq: heartbeatRunEvents.seq, payload: heartbeatRunEvents.payload })
      .from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, run.binding.runId)))
      .sort((left, right) => Number(left.seq) - Number(right.seq));
    const expected = durable.map((row) => {
      const parsed = validatePrpEvent(row.payload?.prpEvent);
      if (!parsed.ok) throw new Error("fixture row must hold a valid PRP event");
      return `${JSON.stringify({
        ts: TIMESTAMP,
        attemptId: run.handle.attemptId,
        stream: "stdout",
        chunk: formatNativeRunLogEvent(parsed.event),
        seq: Number(row.seq),
      })}\n`;
    }).join("");
    expect(run.content).toBe(expected);
    expect(run.summary.bytes).toBe(Buffer.byteLength(expected));

    const after = await readAll(openStore(run.provider), run.handle);
    expect(after).toBe(expected);
  });

  it.each([
    ["without redactChunks", undefined],
    ["with redactChunks", { redactChunks: (chunk: string) => [chunk] }],
  ] as const)("rejects one byte of an event payload changed in the source row %s", async (_label, options) => {
    const run = await exportRun((binding) => [1, 2, 3].map((seq) => event(binding, seq)));
    const mutated: PrpEvent = { ...run.events[1]!, payload: { text: "payload-X" } };
    await db.execute(sql`update heartbeat_run_events
      set payload=${JSON.stringify({ prpEvent: mutated })}::jsonb,
          source_payload_sha256=${nativeSha256(mutated)}
      where run_id=${run.binding.runId} and seq=2`);

    const result = await coverage(run.binding, run.content, options);
    expect(result.covered, `coverage must reject the payload change at ${nameOf(mutated)}`).toBe(false);
    if (!result.covered) console.log(`not covered at ${nameOf(mutated)}: ${result.error.message}`);
    expect(await readAll(openStore(run.provider), run.handle)).toBe(run.content);
  });

  it("control: a run with a missing event still rejects and names that seq", async () => {
    const run = await exportRun((binding) => [1, 2, 3].map((seq) => event(binding, seq)));
    const missing = event(run.binding, 4);
    await persist(run.binding, missing, 4);

    const result = await coverage(run.binding, run.content);
    expect(result.covered, `coverage must reject missing ${nameOf(missing)}`).toBe(false);
    if (!result.covered) console.log(`not covered at missing ${nameOf(missing)}: ${result.error.message}`);
  });

  it("control: the existing base64 image omission allowance still covers the run", async () => {
    const imageData = "A".repeat(1200);
    const omitImage = (chunk: string) => redactCanonicalNativeRunLogChunk(chunk, {
      redactIdentity: (value) => value,
      currentUser: { enabled: false },
    });
    const run = await exportRun((binding) => [
      event(binding, 1, { image: { type: "image", source: { type: "base64", data: imageData } } }),
      event(binding, 2),
    ], omitImage);
    expect(run.content).toContain("[omitted base64 image data: 1200 chars]");
    expect(run.content).not.toContain(imageData);

    const plain = await coverage(run.binding, run.content);
    expect(plain.covered, "omitted base64 image must stay covered without redactChunks").toBe(true);
    const redacted = await coverage(run.binding, run.content, { redactChunks: (chunk) => [chunk] });
    expect(redacted.covered, "omitted base64 image must stay covered with redactChunks").toBe(true);
  });
});
