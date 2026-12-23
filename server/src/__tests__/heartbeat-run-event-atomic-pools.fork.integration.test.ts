// Fork: the terminal turn commits with answer custody on the caller's pool.
// Watch both real clients; no SQL or parameters leave this process.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, runEventsDb } from "@paperclipai/db";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("atomic turn events across the two pools", () => {
  let db: ReturnType<typeof createDb>;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  const companyId = randomUUID(), agentId = randomUUID();

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("atomic-turn-pools-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Atomic events", issuePrefix: "ATM" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Event agent", role: "engineer", status: "active" });
    await runEventsDb(db).$client.unsafe("select 1");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function makeRun() {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running" });
    return id;
  }

  const sentStatements = async <T>(client: typeof db.$client, action: () => Promise<T>) => {
    const statements: string[] = [];
    const options = client.options as { debug?: unknown };
    const previous = options.debug;
    options.debug = (_connection: number, text: string) => { statements.push(text.trim().replace(/\s+/g, " ")); };
    try { return { result: await action(), statements }; } finally { options.debug = previous; }
  };

  const nativeEvent = (runId: string, sourceSeq: number, eventType = "item.delta") => ({
    companyId, agentId, runId, eventType, stream: "system", level: "info", payload: { prpEvent: { sourceSeq } },
    nativeSource: { sourceInstanceId: "native-writer", sourceEventId: `native-writer:${sourceSeq}`, sourceSeq,
      protocolSchemaVersion: 1, canonicalPayload: { sourceSeq } },
  });

  const finalMessage = (runId: string, sourceSeq: number) => {
    const event = nativeEvent(runId, sourceSeq, "item.completed");
    const prpEvent = { sourceSeq, payload: { kind: "agentMessage", channel: "final", text: "Done" } };
    return { ...event, payload: { prpEvent }, nativeSource: { ...event.nativeSource, canonicalPayload: prpEvent } };
  };
  const nativeTaskRun = async (title: string) => {
    const runId = await makeRun();
    const [issue] = await db.insert(issues).values({ companyId, title }).returning();
    await db.update(heartbeatRuns).set({ nativeIssueId: issue!.id, runtimeMode: "native" }).where(eq(heartbeatRuns.id, runId));
    return runId;
  };

  it("keeps the transaction for the last events of a turn and a run, and one statement for progress-only events", async () => {
    const runId = await nativeTaskRun("Last events");
    const events = [
      ["tool.execution.started", nativeEvent(runId, 1, "tool.execution.started")],
      ["tool.execution.progressed", nativeEvent(runId, 2, "tool.execution.progressed")],
      ["tool.execution.completed", nativeEvent(runId, 3, "tool.execution.completed")],
      ["item.completed (not a final message)", nativeEvent(runId, 4, "item.completed")],
      ["item.completed (final message)", finalMessage(runId, 5)],
      ["run.result.accepted", nativeEvent(runId, 6, "run.result.accepted")],
      ["turn.completed", nativeEvent(runId, 7, "turn.completed")],
      ["turn.failed", nativeEvent(runId, 8, "turn.failed")],
      ["turn.cancelled", nativeEvent(runId, 9, "turn.cancelled")],
      ["turn.interrupted", nativeEvent(runId, 10, "turn.interrupted")],
    ] as const;
    const paths: Array<[string, string]> = [];
    for (const [name, input] of events) {
      const main = await sentStatements(db.$client, () =>
        sentStatements(runEventsDb(db).$client, () => appendHeartbeatRunEvent(db, input)));
      const writes = (statements: string[]) => statements.filter(text => /insert into "?heartbeat_run_events"?/i.test(text));
      const eventsPool = main.result.statements;
      const onMain = name === "turn.completed";
      const statements = (onMain ? main.statements : eventsPool).filter(text => !text.includes("pg_catalog"));
      expect(writes(onMain ? eventsPool : main.statements), name).toHaveLength(0);
      expect(writes(statements), name).toHaveLength(1);
      expect(main.result.result.row.eventType).toBe(input.eventType);
      if (/^begin/i.test(statements[0] ?? "")) {
        expect(statements.at(-1), name).toMatch(/^commit/i);
        paths.push([name, "transaction"]);
      } else {
        expect(statements, name).toHaveLength(1);
        paths.push([name, "one statement"]);
      }
    }
    expect(paths).toEqual([
      ["tool.execution.started", "one statement"],
      ["tool.execution.progressed", "one statement"],
      ["tool.execution.completed", "one statement"],
      ["item.completed (not a final message)", "one statement"],
      ["item.completed (final message)", "transaction"],
      ["run.result.accepted", "transaction"],
      ["turn.completed", "transaction"],
      ["turn.failed", "transaction"],
      ["turn.cancelled", "transaction"],
      ["turn.interrupted", "transaction"],
    ]);
  });
});
