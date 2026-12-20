/**
 * Compare the same streamed turn on opposite sides of the deployment switch.
 *
 * One synthetic recorded provider stream (fake-codex-app-server --stream-twin)
 * runs through the real runner and server twice: twin A with the runner's
 * coalescing off (PAPERCLIP_RUN_EVENT_COALESCE_MS unset), twin B with 200 ms.
 * The proofs compare what readers get from the two runs' rows:
 * - P1: session and turn events (and the runner's session identity) are equal.
 * - P2: every item's joined delta text and its completed text are equal. The
 *       only difference allowed is B MORE redacted, reported by name.
 * - P3: twin A's rows are unchanged by running B.
 * - P4: event pages (200 and 7 rows), the run-log coverage verifier, the
 *       conversation read, the deliverable-text observation and the history
 *       checker's admission query read B whole, the same as A; and the real
 *       run-log exporter and coverage verifier, on both twins' events replayed
 *       through the production append path.
 */
import { fakeCodexAppServer as fakeCodexBinary } from "../../__tests__/helpers/native-restart.js";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { createHash, randomUUID } from "node:crypto";
import { existsSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import { tmpdir } from "node:os";
import { resolve } from "node:path";

import { and, asc, eq, gt, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, type Db } from "@paperclipai/db";

import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "../../__tests__/helpers/embedded-postgres.js";
import { runnerPrpWebSocketInternals, setupRunnerPrpWebSocketServer } from "../../realtime/runner-prp-ws.js";
import { conversationEventCondition } from "../heartbeat/conversation-events.js";
import { executeNativeCodexRunner } from "./native-codex-runner.js";
import { createNativeDeliverableTextObservation } from "./native-deliverable-text.js";
import { createNativeRunLogCoverageVerifier, createNativeRunLogExporter, formatNativeRunLogEvent } from "./native-run-log-export.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { redactEventPayload } from "../../redaction.js";
import { nativeSha256 } from "./canonical.js";
import { validatePrpEvent } from "../../vendor/paperclip-runner/index.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const runnerBinary = defaultCapabilityRunnerdBinary();
const describeEmbeddedPostgres = describe.skipIf(!embeddedPostgresSupport.supported || !existsSync(runnerBinary) || !existsSync(fakeCodexBinary));
const TWIN_ITEMS = ["twin-reasoning", "twin-progress", "twin-secret"] as const;
const REDACTION_MARK = /\[REDACTED[^\]]*\]/g;

type Row = typeof heartbeatRunEvents.$inferSelect;
type Envelope = { eventType: string; itemId?: string; turnId?: string; payload: Record<string, unknown> };

function envelope(row: Row): Envelope | null {
  const event = (row.payload as { prpEvent?: Envelope } | null)?.prpEvent;
  return event && typeof event === "object" ? event : null;
}

function itemTexts(rows: readonly Row[]) {
  const items = new Map<string, { deltas: string[]; completed: string | null }>();
  for (const row of rows) {
    const event = envelope(row);
    // The envelope's itemId is the run's bound item; the provider item is in the payload.
    const id = (event?.payload.itemId as string | undefined) ?? event?.itemId;
    if (!event || !id || !["item.delta", "item.completed"].includes(event.eventType)) continue;
    const entry = items.get(id) ?? { deltas: [], completed: null };
    const text = typeof event.payload.text === "string" ? event.payload.text : "";
    if (event.eventType === "item.delta") entry.deltas.push(text);
    else entry.completed = text;
    items.set(id, entry);
  }
  return items;
}

/** A's text equals B's, or B is A with more of it replaced by redaction marks. */
function textVerdict(a: string, b: string): "equal" | "b_more_redacted" | "different" {
  if (a === b) return "equal";
  const marks = [...b.matchAll(REDACTION_MARK)];
  if (marks.length === 0) return "different";
  const pattern = new RegExp(`^${b.split(REDACTION_MARK).map((part) =>
    part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("[\\s\\S]*?")}$`);
  return pattern.test(a) ? "b_more_redacted" : "different";
}

/**
 * Values that differ between any two runs by construction: process and launch
 * ids, receipt ids, the digest of the run's own task content, and the launch
 * configuration fingerprint (it covers the runner environment, which differs
 * by the knob itself).
 */
const RUN_SPECIFIC_KEYS = new Set(["processId", "processGroupId", "launchId", "configurationFingerprint", "operationReceiptId"]);

/** Each event without what differs between two runs by construction. */
function comparable(row: Row, ids: readonly string[]) {
  const event = envelope(row);
  if (!event) return { eventType: row.eventType, message: row.message };
  let text = JSON.stringify({ eventType: event.eventType, itemId: event.itemId ?? null, payload: event.payload });
  ids.forEach((id, index) => { text = text.replaceAll(id, `<id${index}>`); });
  const blank = (value: unknown, parent: string): unknown => {
    if (Array.isArray(value)) return value.map((child) => blank(child, parent));
    if (!value || typeof value !== "object") return value;
    return Object.fromEntries(Object.entries(value).map(([key, child]) => [key,
      RUN_SPECIFIC_KEYS.has(key) || (key === "digest" && parent === "content") ? "<run-specific>" : blank(child, key)]));
  };
  return blank(JSON.parse(text), "");
}

async function closeServer(server: Server | null): Promise<void> {
  if (!server) return;
  server.closeAllConnections();
  if (!server.listening) return;
  await new Promise<void>((resolveClose, rejectClose) => {
    server.close((error) => error ? rejectClose(error) : resolveClose());
  });
}

async function runRows(db: Db, runId: string) {
  return db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq));
}

describeEmbeddedPostgres("run-event coalescing twins", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let runtimeRoot: string | null = null;
  let server: Server | null = null;
  let db: Db;
  const twins: Record<"a" | "b", { companyId: string; runId: string; ids: string[]; rows: Row[] }> = {} as never;
  let aSnapshotBeforeB: string[] = [];

  async function runTwin(name: "a" | "b", environment: Record<string, string>) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Coalescing twin ${name}`, issuePrefix: `CT${name.toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: `Twin ${name}`, role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} });
    const issue = { id: issueId, title: "Stream the coalescing twin", description: "Synthetic.", reviewPolicy: null };
    await db.insert(issues).values({ id: issueId, companyId, identifier: `CT${name.toUpperCase()}-1`, title: issue.title,
      description: issue.description, status: "in_progress", priority: "medium", workMode: "standard", assigneeAgentId: agentId });
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running",
      invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId } }).returning();
    if (!run) throw new Error("Failed to seed the twin run");
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: `lease-coalescing-twin-${name}` });
    const logs: string[] = [];
    const root = resolve(runtimeRoot!, name);
    const result = await executeNativeCodexRunner({
      db, companyId, issueId, runId, agentId,
      runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId,
      normalizedSessionId: native.normalizedSessionId, turnId: native.turnId, itemId: native.itemId,
      cwd: tmpdir(), prompt: "Stream the coalescing twin.", model: "test-model", resumeProviderSessionId: null,
      completionContract: native.completionContract, timeoutMs: 60_000, environment, runnerBinary, runtimeRoot: root,
      providerLaunch: {
        command: fakeCodexBinary,
        args: ["--state-file", resolve(root, "fake-codex-state.json"), "--call-log", resolve(root, "fake-codex-calls.log"),
          "--require-dynamic-tool", "--emit-tool-call", "--stream-twin",
          "--expected-canonical-task-context", JSON.stringify({ companyId, actorId: agentId, taskId: issueId, runId })],
        providerVersion: "fake-codex-stream",
      },
      onLog: async (_stream, chunk) => { logs.push(chunk); },
      onSpawn: async () => undefined,
    }).catch((error) => { throw new Error(`${error instanceof Error ? error.message : String(error)}\n${logs.join("")}`); });
    expect(result).toMatchObject({ exitCode: 0, timedOut: false });
    const ids = [companyId, agentId, issueId, runId, native.runnerInstanceId, native.environmentLeaseId,
      native.normalizedSessionId, native.turnId, native.itemId].filter((id): id is string => typeof id === "string" && id.length > 0);
    twins[name] = { companyId, runId, ids, rows: await runRows(db, runId) };
  }

  const snapshot = (rows: readonly Row[]) => rows.map((row) =>
    `${row.id}:${row.seq}:${createHash("sha256").update(JSON.stringify(row.payload)).digest("hex")}`);

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-coalescing-twins-");
    runtimeRoot = await mkdtemp(resolve(tmpdir(), "native-coalescing-twins-"));
    server = createServer();
    await new Promise<void>((resolveListen) => server!.listen(0, "127.0.0.1", resolveListen));
    setupRunnerPrpWebSocketServer(server);
    db = createDb(temporary.connectionString);
    await runTwin("a", { PAPERCLIP_RUN_EVENT_COALESCE_MS: "0" });
    aSnapshotBeforeB = snapshot(twins.a.rows);
    await runTwin("b", { PAPERCLIP_RUN_EVENT_COALESCE_MS: "200" });
    // Regenerates the UI twin fixture (ui/src/adapters/paperclip-runner/__fixtures__/coalescing-twins.json):
    // both twins' PRP events, without the credential item, with the run-specific ids replaced.
    if (process.env.COALESCING_TWINS_FIXTURE) {
      const events = (twin: typeof twins.a) => twin.rows.map((row) => envelope(row))
        .filter((event): event is Envelope => event !== null && event.payload.itemId !== "twin-secret")
        .map((event) => {
          let text = JSON.stringify(event);
          twin.ids.forEach((id, index) => { text = text.replaceAll(id, `twin-id-${index}`); });
          return JSON.parse(text) as Envelope;
        });
      writeFileSync(process.env.COALESCING_TWINS_FIXTURE, `${JSON.stringify({ a: events(twins.a), b: events(twins.b) }, null, 1)}\n`);
    }
    if (process.env.COALESCING_TWINS_DUMP) {
      for (const name of ["a", "b"] as const) writeFileSync(`${process.env.COALESCING_TWINS_DUMP}.${name}.json`, JSON.stringify(twins[name].rows.map((row) => {
        const event = envelope(row);
        return [row.seq, row.eventType, event?.itemId ?? null, (event?.payload as { itemId?: string } | undefined)?.itemId ?? null,
          typeof event?.payload.text === "string" ? event.payload.text.slice(0, 24) : null];
      }), null, 0));
      const write = writeFileSync;
      const settledDump = (twin: typeof twins.a) => twin.rows
        .filter((row) => !["item.delta", "tool.execution.progressed"].includes(row.eventType))
        .map((row) => comparable(row, twin.ids));
      write(`${process.env.COALESCING_TWINS_DUMP}.settled.json`, JSON.stringify({ a: settledDump(twins.a), b: settledDump(twins.b) }));
      const mismatched = (twin: typeof twins.a) => twin.rows.filter((row) => row.sourceEventId !== null).flatMap((row) => {
        const validated = validatePrpEvent(envelope(row));
        return validated.ok && nativeSha256(validated.event) === row.sourcePayloadSha256 ? [] : [[row.seq, row.eventType, validated.ok]];
      });
      write(`${process.env.COALESCING_TWINS_DUMP}.sha.json`, JSON.stringify({ a: mismatched(twins.a), b: mismatched(twins.b) }));
    }
  }, 120_000);

  afterAll(async () => {
    runnerPrpWebSocketInternals.resetForTests();
    await closeServer(server);
    await temporary?.cleanup();
    if (runtimeRoot) await rm(runtimeRoot, { recursive: true, force: true });
  });

  it("P2: every twin item has equal text; B has far fewer delta rows", () => {
    const a = itemTexts(twins.a.rows), b = itemTexts(twins.b.rows);
    const report: Record<string, unknown> = {};
    for (const id of TWIN_ITEMS) {
      const left = a.get(id), right = b.get(id);
      expect(left && right, id).toBeTruthy();
      const joined = textVerdict(left!.deltas.join(""), right!.deltas.join(""));
      const completed = textVerdict(left!.completed ?? "", right!.completed ?? "");
      report[id] = { deltaRows: [left!.deltas.length, right!.deltas.length], joined, completed };
      expect(joined, `${id} joined delta text`).not.toBe("different");
      expect(completed, `${id} completed text`).toBe("equal");
      if (id === "twin-progress") {
        console.info("reply delta rows (off/on)", left!.deltas.length, right!.deltas.length);
        expect(left!.deltas).toHaveLength(600);
        expect(right!.deltas.length).toBeLessThanOrEqual(60);
      }
    }
    console.info("coalescing twins P2", JSON.stringify(report));
    if (process.env.COALESCING_TWINS_DUMP) {
      writeFileSync(`${process.env.COALESCING_TWINS_DUMP}.p2.json`, JSON.stringify(report));
    }
    const deltaRows = (rows: readonly Row[]) => rows.filter((row) => row.eventType === "item.delta").length;
    expect(deltaRows(twins.b.rows)).toBeLessThanOrEqual(deltaRows(twins.a.rows) / 10);
  });

  it("P1 and P2: every other event is the same, in the same order, including empty progress", () => {
    const settled = (twin: typeof twins.a) => twin.rows
      .filter((row) => row.eventType !== "item.delta")
      .map((row) => comparable(row, twin.ids));
    expect(settled(twins.b)).toEqual(settled(twins.a));
    const progress = (rows: readonly Row[]) => rows.filter((row) => row.eventType === "tool.execution.progressed")
      .map((row) => envelope(row)?.payload.output);
    expect(progress(twins.a.rows)).toEqual(["", "", "checked\n"]);
    expect(progress(twins.b.rows)).toEqual(progress(twins.a.rows));
  });

  it("P6: a credential split across two chunks is MORE redacted in B, stored and read", () => {
    const stored = (twin: typeof twins.a) => itemTexts(twin.rows).get("twin-secret")!.deltas.join("");
    // Read path: the events API applies redactEventPayload to each row (on a copy: it may edit in place).
    const read = (twin: typeof twins.a) => itemTexts(twin.rows.map((row) =>
      ({ ...row, payload: redactEventPayload(structuredClone(row.payload) as Record<string, unknown>) }) as Row))
      .get("twin-secret")!.deltas.join("");
    const observed = { aStored: stored(twins.a), bStored: stored(twins.b), aRead: read(twins.a), bRead: read(twins.b) };
    const verdicts = { stored: textVerdict(observed.aStored, observed.bStored), read: textVerdict(observed.aRead, observed.bRead) };
    if (process.env.COALESCING_TWINS_DUMP) {
      writeFileSync(`${process.env.COALESCING_TWINS_DUMP}.p6.json`, JSON.stringify({ verdicts, ...observed }));
    }
    // Today (twin A) each half passes the credential patterns alone: the synthetic credential is stored
    // and read in clear across two delta rows (its completed item is masked whole). In B the halves sit
    // in one merged delta and are masked. B is MORE redacted; never less.
    expect(verdicts).toEqual({ stored: "b_more_redacted", read: "b_more_redacted" });
    expect(observed.aStored).toContain("ghijklmnopqrstu0123");
    expect(observed.aRead).toContain("ghijklmnopqrstu0123");
    expect(observed.bStored).not.toContain("ghijklmnopqrstu0123");
    expect(observed.bRead).not.toContain("ghijklmnopqrstu0123");
  });

  it("P3: running B leaves A's rows unchanged", async () => {
    expect(snapshot(await runRows(db, twins.a.runId))).toEqual(aSnapshotBeforeB);
  });

  it("P4: event pages of 200 and of 7 rows reassemble every item whole", async () => {
    for (const twin of [twins.a, twins.b]) {
      for (const limit of [200, 7]) {
        const paged: Row[] = [];
        for (let after = 0; ;) {
          const page = await db.select().from(heartbeatRunEvents)
            .where(and(eq(heartbeatRunEvents.runId, twin.runId), gt(heartbeatRunEvents.seq, after)))
            .orderBy(asc(heartbeatRunEvents.seq)).limit(limit);
          if (page.length === 0) break;
          paged.push(...page);
          after = page.at(-1)!.seq;
        }
        expect(paged.map((row) => row.seq)).toEqual(twin.rows.map((row) => row.seq));
        expect([...itemTexts(paged)]).toEqual([...itemTexts(twin.rows)]);
      }
    }
  });

  it("P4: the real run-log exporter and its coverage verifier read B whole", async () => {
    // This harness writes rows through the coordinator store, whose source digest is
    // 'sha256:'-prefixed (native-run-coordinator-store.ts:64-66) while the exporter checks a plain
    // nativeSha256 (native-run-log-export.ts:81), so its rows never pass source integrity, in either
    // twin. Replay each twin's events through the production append path (heartbeat-run-events,
    // as paperclip-control-plane-port does) into a fresh run, then export and verify that.
    const exported: Record<"a" | "b", Map<string, { deltas: string[]; completed: string | null }>> = {} as never;
    for (const name of ["a", "b"] as const) {
      const twin = twins[name];
      const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, twin.runId));
      const replayRunId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: replayRunId, companyId: twin.companyId, agentId: source!.agentId,
        status: "running", invocationSource: "assignment", triggerDetail: "system", contextSnapshot: source!.contextSnapshot });
      for (const row of twin.rows.filter((candidate) => candidate.sourceEventId !== null)) {
        const event = JSON.parse(JSON.stringify(envelope(row)).replaceAll(twin.runId, replayRunId)) as Envelope & {
          sourceInstanceId: string; sourceEventId: string; sourceSeq: number; schemaVersion: number };
        await appendHeartbeatRunEvent(db, { companyId: twin.companyId, runId: replayRunId, agentId: source!.agentId,
          eventType: event.eventType, stream: "system", level: "info", payload: { prpEvent: event },
          nativeSource: { sourceInstanceId: event.sourceInstanceId, sourceEventId: event.sourceEventId,
            sourceSeq: event.sourceSeq, protocolSchemaVersion: event.schemaVersion, canonicalPayload: event } });
      }
      const lines: string[] = [];
      const exporter = createNativeRunLogExporter({ db, companyId: twin.companyId, runId: replayRunId, afterCursor: 0,
        enqueue: async (_cursor, chunk) => { lines.push(chunk); }, flush: async () => undefined });
      await exporter.recover();
      const replayed = await runRows(db, replayRunId);
      expect(lines).toHaveLength(replayed.length);
      const verifier = createNativeRunLogCoverageVerifier(db, twin.companyId, replayRunId);
      for (const chunk of lines) await verifier.write(Buffer.from(`${JSON.stringify({ stream: "stdout", chunk })}\n`));
      expect(await verifier.finish()).toBe(replayed.at(-1)!.seq);
      exported[name] = itemTexts(lines.map((line) => ({ payload: JSON.parse(line) as { event: Envelope } }))
        .map(({ payload }) => ({ payload: { prpEvent: payload.event } }) as unknown as Row));
    }
    for (const id of TWIN_ITEMS) {
      expect(textVerdict(exported.a.get(id)!.deltas.join(""), exported.b.get(id)!.deltas.join("")), id).not.toBe("different");
      expect(exported.b.get(id)!.completed).toBe(exported.a.get(id)!.completed);
    }
  });

  it("P4: the conversation read and the deliverable-text observation read B as A", async () => {
    const conversation = async (runId: string) => itemTexts(await db.select().from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), conversationEventCondition(runId)))
      .orderBy(asc(heartbeatRunEvents.seq)));
    const a = await conversation(twins.a.runId), b = await conversation(twins.b.runId);
    expect([...b.keys()]).toEqual([...a.keys()]);
    for (const [id, entry] of a) {
      expect(textVerdict(entry.deltas.join(""), b.get(id)!.deltas.join("")), id).not.toBe("different");
      expect(b.get(id)!.completed).toBe(entry.completed);
    }
    const kinds = (rows: readonly Row[]) => {
      const observe = createNativeDeliverableTextObservation();
      return [...new Set(rows.map((row) => envelope(row)).filter((event) => event !== null)
        .map((event) => observe(event as never)).filter(Boolean))];
    };
    expect(kinds(twins.b.rows)).toEqual(kinds(twins.a.rows));
  });

  it("preserves run status and turn boundaries", async () => {
    const widestGap = (rows: readonly Row[]) => rows.slice(1).reduce((widest, row, index) =>
      Math.max(widest, row.createdAt.getTime() - rows[index]!.createdAt.getTime()), 0);
    // B's events are never further apart than A's by more than the hold plus the 250 ms read timeout.
    expect(widestGap(twins.b.rows)).toBeLessThanOrEqual(widestGap(twins.a.rows) + 450 + 250);
    const closecp = (rows: readonly Row[]) => rows.filter((row) =>
      ["turn.submitted", "turn.completed", "turn.cancelled"].includes(row.eventType)).map((row) => row.eventType);
    expect(closecp(twins.b.rows)).toEqual(closecp(twins.a.rows));
    const status = async (runId: string) => (await db.select({ status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0];
    expect(await status(twins.b.runId)).toEqual(await status(twins.a.runId));
    const lastEvent = (rows: readonly Row[]) => rows.at(-1)!.createdAt.getTime();
    for (const twin of [twins.a, twins.b]) expect(Date.now() - lastEvent(twin.rows)).toBeLessThan(15 * 60_000);
  });

  it("P4: the history checker's admission query admits both twins", async () => {
    for (const twin of [twins.a, twins.b]) {
      const [admitted] = await db.execute<{ admitted: boolean }>(sql`select exists (
        select 1 from heartbeat_run_events e where e.company_id = ${twin.companyId} and e.run_id = ${twin.runId}
          and e.event_type in ('turn.accepted', 'turn.started', 'session.started', 'session.resumed', 'run.attached')
      ) as admitted`);
      expect(admitted?.admitted).toBe(true);
    }
  });
});
