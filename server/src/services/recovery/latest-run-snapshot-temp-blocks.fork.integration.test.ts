// test-budget:allow-standalone-db: measure the real recovery latest-run reads on a 6 MB snapshot with work_mem=4MB; fork-only RED for the jsonb_each temp-file spill.
import { randomBytes, randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns,
  issues,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "../../__tests__/helpers/embedded-postgres.js";
import { recoveryRunContextColumn } from "./run-context-read.js";
import { recoveryRunResultColumn } from "./run-result-read.js";
import { recoveryService } from "./service.js";

const support = await getEmbeddedPostgresTestSupport();

type CapturedQuery = { query: string; params: unknown[] };
type QueryMeasurement = {
  tempBlocksWritten: number;
  tempBlocksRead: number;
  executionTimeMs: number;
  planningTimeMs: number;
};

const SIX_MB_PAYLOAD = randomBytes(4_500_000).toString("base64"); // 6,000,000 characters
const FIFTY_KB_PAYLOAD = randomBytes(37_500).toString("base64"); // 50,000 characters

const contextKeyNames = [
  "issueId", "taskId", "retryReason", "source", "wakeReason",
  "workspaceWaitIssueId", "workspaceReviewStageId", "workspaceWaiterId",
  "handoffReason", "handoffRequired", "handoffAttempt", "maxHandoffAttempts",
  "sourceRunId", "resumeFromRunId", "missingDisposition",
  "providerQuotaRetryNotBefore", "transientRetryNotBefore",
  "dispositionRepairAttempt", "dispositionRepairFingerprint", "legacyDispositionEpisode",
  "reviewPathRecoveryAttempt", "reviewPathConsumedRef", "interactionId", "approvalId",
  "clearReason", "monitorAttemptCount", "wakeCommentIds", "wakeCommentId", "commentId",
  "externalChatContinuation", "paperclipWake", "paperclipWorkspace",
  "strandedSucceededAttempt", "strandedSucceededMaxAttempts", "strandedSucceededSourceRunId",
] as const;

const contextKeyArraySql = contextKeyNames.map((key) => `'${key.replaceAll("'", "''")}'`).join(", ");

// Test-only sketch, NOT a product change: probe the key list with `?` and `->`
// instead of expanding every key/value pair through a set-returning function.
const alternativeContextProjectionSql = `
  case when "context_snapshot" is null then null else (
    select coalesce(jsonb_object_agg(keys.k, case keys.k
      when 'paperclipWake' then jsonb_build_object(
        'externalInteractionContinuation', "context_snapshot" -> 'paperclipWake' -> 'externalInteractionContinuation')
      when 'paperclipWorkspace' then jsonb_build_object(
        'mode', "context_snapshot" -> 'paperclipWorkspace' -> 'mode')
      else "context_snapshot" -> keys.k end), '{}'::jsonb)
    from unnest(array[${contextKeyArraySql}]::text[]) as keys(k)
    where jsonb_typeof("context_snapshot") = 'object' and "context_snapshot" ? keys.k
  ) end
`;

function literalSql(value: unknown, type: string): string {
  if (value === null || value === undefined) return `NULL::${type}`;
  if (value instanceof Date) return `'${value.toISOString()}'::${type}`;
  if (typeof value === "number" || typeof value === "bigint") return `${String(value)}::${type}`;
  if (typeof value === "boolean") return `${value ? "TRUE" : "FALSE"}::${type}`;
  return `'${String(value).replaceAll("'", "''")}'::${type}`;
}

describe.skipIf(!support.supported)("recovery latest-run snapshot reads stay under work_mem", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("recovery-latest-run-temp-");
    db = createDb(database.connectionString, { maxConnections: 1 });
    db.$client.options.onnotice = () => {};
    await db.$client.unsafe("SET work_mem = '4MB'");
    const [workMem] = await db.$client.unsafe("SHOW work_mem");
    expect(workMem?.work_mem).toBe("4MB");
    const [company] = await db.insert(companies).values({ name: "Recovery snapshot measure", issuePrefix: "RSM" }).returning();
    const [agent] = await db.insert(agents).values({
      companyId: company.id,
      name: "Recovery snapshot agent",
      role: "engineer",
      status: "active",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    }).returning();
    companyId = company.id;
    agentId = agent.id;
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  async function seedTask(options: {
    label: string;
    latest: "large" | "small";
    kind: "context" | "result";
  }) {
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: options.label,
      status: "in_progress",
      assigneeAgentId: agentId,
    });
    const older = new Date("2026-01-01T00:00:00Z");
    const newer = new Date("2026-01-02T00:00:00Z");
    const largeRunId = randomUUID();
    const smallRunId = randomUUID();
    const large = options.kind === "context"
      ? { id: largeRunId, companyId, agentId, status: "succeeded", createdAt: options.latest === "large" ? newer : older,
          contextSnapshot: { issueId, droppedUnkeptPayload: SIX_MB_PAYLOAD }, resultJson: null }
      : { id: largeRunId, companyId, agentId, status: "succeeded", createdAt: options.latest === "large" ? newer : older,
          contextSnapshot: { issueId, wakeReason: "assignment" },
          resultJson: { errorFamily: "transient_upstream", droppedUnkeptPayload: SIX_MB_PAYLOAD } };
    const small = options.kind === "context"
      ? { id: smallRunId, companyId, agentId, status: "succeeded", createdAt: options.latest === "small" ? newer : older,
          contextSnapshot: { issueId, droppedUnkeptPayload: FIFTY_KB_PAYLOAD }, resultJson: null }
      : { id: smallRunId, companyId, agentId, status: "succeeded", createdAt: options.latest === "small" ? newer : older,
          contextSnapshot: { issueId, wakeReason: "assignment" },
          resultJson: { errorFamily: "transient_upstream", droppedUnkeptPayload: FIFTY_KB_PAYLOAD } };
    await db.insert(heartbeatRuns).values([large as typeof heartbeatRuns.$inferInsert, small as typeof heartbeatRuns.$inferInsert]);
    return { issueId, largeRunId, smallRunId };
  }

  async function measureCaptured(captured: CapturedQuery): Promise<QueryMeasurement> {
    const stmtName = `probe_${randomUUID().replaceAll("-", "").slice(0, 12)}`;
    await db.$client.unsafe("SET plan_cache_mode = force_generic_plan");
    try {
      await db.$client.unsafe(`PREPARE ${stmtName} AS ${captured.query}`);
      const [meta] = await db.$client`select parameter_types::text[] as parameter_types
        from pg_prepared_statements where name = ${stmtName}`;
      const types = (meta?.parameter_types as string[] | undefined) ?? [];
      expect(types.length).toBe(captured.params.length);
      const argsSql = captured.params.map((value, index) => literalSql(value, types[index] ?? "text")).join(", ");
      const [explained] = await db.$client.unsafe(
        `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE ${stmtName}(${argsSql})`,
      );
      const top = (explained?.["QUERY PLAN"] as Array<{
        Plan: Record<string, unknown>;
        "Execution Time": number;
        "Planning Time": number;
      }>)[0]!;
      return {
        tempBlocksWritten: Number(top.Plan["Temp Written Blocks"] ?? 0),
        tempBlocksRead: Number(top.Plan["Temp Read Blocks"] ?? 0),
        executionTimeMs: Number(top["Execution Time"]),
        planningTimeMs: Number(top["Planning Time"]),
      };
    } finally {
      await db.$client.unsafe(`DEALLOCATE ${stmtName}`).catch(() => {});
      await db.$client.unsafe("RESET plan_cache_mode").catch(() => {});
    }
  }

  async function readLatestThroughRecoveryService(issueId: string, prepared: boolean): Promise<CapturedQuery[]> {
    const serviceDb = prepared
      ? db
      : new Proxy(db, {
          has(target, prop) {
            if (prop === "_") return false;
            return Reflect.has(target, prop);
          },
        }) as typeof db;
    expect("_" in serviceDb).toBe(prepared);
    const captured: CapturedQuery[] = [];
    const previousDebug = db.$client.options.debug;
    db.$client.options.debug = (_connection, query, parameters) => {
      if (query.includes("jsonb_each") && query.includes("order by") && query.includes('"runner_profile_json"')) {
        captured.push({ query, params: [...parameters] });
      }
    };
    try {
      const service = recoveryService(serviceDb, { enqueueWakeup: async () => null });
      await service.reconcileStrandedAssignedIssues({ companyId, issueId });
    } finally {
      db.$client.options.debug = previousDebug;
    }
    return captured;
  }

  async function captureContextTextRead(runId: string) {
    const captured: CapturedQuery[] = [];
    const previousDebug = db.$client.options.debug;
    db.$client.options.debug = (_connection, query, parameters) => {
      if (query.includes("jsonb_each") && query.includes('"context_snapshot"') && query.includes('"heartbeat_runs"."id" =')) {
        captured.push({ query, params: [...parameters] });
      }
    };
    try {
      const [row] = await db.select({
        text: sql<string | null>`(${recoveryRunContextColumn})::text`,
      }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const text = row?.text ?? null;
      return { context: text === null ? null : JSON.parse(text) as unknown, text, captured };
    } finally {
      db.$client.options.debug = previousDebug;
    }
  }

  async function captureResultJsonRead(runId: string) {
    const captured: CapturedQuery[] = [];
    const previousDebug = db.$client.options.debug;
    db.$client.options.debug = (_connection, query, parameters) => {
      if (query.includes("jsonb_each") && query.includes('"result_json"') && query.includes('"heartbeat_runs"."id" =')) {
        captured.push({ query, params: [...parameters] });
      }
    };
    try {
      const [row] = await db.select({
        resultJson: recoveryRunResultColumn,
      }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      return { row, captured };
    } finally {
      db.$client.options.debug = previousDebug;
    }
  }

  async function readResultText(runId: string) {
    const [row] = await db.select({
      text: sql<string | null>`(${recoveryRunResultColumn})::text`,
    }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const text = row?.text ?? null;
    return { resultJson: text === null ? null : JSON.parse(text) as unknown, text };
  }

  async function expectedCanonicalText(expected: unknown): Promise<string | null> {
    if (expected === null) return null;
    const [row] = await db.$client.unsafe("select ($1::jsonb)::text as text", [JSON.stringify(expected)]);
    return (row?.text as string | undefined) ?? null;
  }

  it("the latest-issue-run read of a run with a 6 MB context snapshot writes 0 temp blocks", async () => {
    const measurements: Array<{ path: string; call: number; blocks: number; ms: number }> = [];
    for (const prepared of [true, false]) {
      const path = prepared ? "prepared" : "non-prepared";
      const task = await seedTask({ label: `Large context ${path}`, latest: "large", kind: "context" });
      const captured = await readLatestThroughRecoveryService(task.issueId, prepared);
      expect(captured.length, `${path} path must call the real latest-issue-run read`).toBeGreaterThan(0);
      for (const [call, query] of captured.entries()) {
        const measured = await measureCaptured(query);
        measurements.push({ path, call, blocks: measured.tempBlocksWritten, ms: measured.executionTimeMs });
      }
    }
    const blocksWritten = measurements.map((entry) => entry.blocks);
    expect(
      blocksWritten,
      `the latest-issue-run read wrote temp blocks for a 6 MB context snapshot (work_mem=4MB): ${JSON.stringify(measurements)}`,
    ).toEqual(measurements.map(() => 0));
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("the latest-issue-run read of a run with a 50 KB context snapshot writes 0 temp blocks", async () => {
    for (const prepared of [true, false]) {
      const path = prepared ? "prepared" : "non-prepared";
      const task = await seedTask({ label: `Small context ${path}`, latest: "small", kind: "context" });
      const captured = await readLatestThroughRecoveryService(task.issueId, prepared);
      expect(captured.length, `${path} path must call the real latest-issue-run read`).toBeGreaterThan(0);
      for (const query of captured) {
        const measured = await measureCaptured(query);
        expect(measured.tempBlocksWritten, `${path} path 50 KB call wrote ${measured.tempBlocksWritten} temp blocks`)
          .toBe(0);
      }
    }
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("the recoveryRunResultColumn read of a run with a 6 MB result_json writes 0 temp blocks", async () => {
    const control = await seedTask({ label: "Result column control", latest: "large", kind: "result" });
    const small = await captureResultJsonRead(control.smallRunId);
    expect(small.captured.length).toBe(1);
    const smallMeasured = await measureCaptured(small.captured[0]!);
    expect(smallMeasured.tempBlocksWritten, `50 KB result_json wrote ${smallMeasured.tempBlocksWritten} temp blocks`).toBe(0);

    const large = await captureResultJsonRead(control.largeRunId);
    expect(large.captured.length).toBe(1);
    const largeMeasured = await measureCaptured(large.captured[0]!);
    expect(large.row?.resultJson, "the real recoveryRunResultColumn projection must be exercised")
      .toEqual({ errorFamily: "transient_upstream" });
    expect(
      largeMeasured.tempBlocksWritten,
      `the recoveryRunResultColumn read of a 6 MB result_json wrote ${largeMeasured.tempBlocksWritten} temp blocks (work_mem=4MB)`,
    ).toBe(0);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("keeps the recoveryRunResultColumn projection byte-identical on the 50 KB and 6 MB result rows", async () => {
    const task = await seedTask({ label: "Result sameness", latest: "large", kind: "result" });
    for (const [name, runId, payload] of [
      ["small", task.smallRunId, FIFTY_KB_PAYLOAD],
      ["large", task.largeRunId, SIX_MB_PAYLOAD],
    ] as const) {
      const row = await readResultText(runId);
      const expected = { errorFamily: "transient_upstream" };
      const expectedText = await expectedCanonicalText(expected);
      expect(row.resultJson, `${name}: parsed result projection`).toEqual(expected);
      expect(row.text, `${name}: result projection canonical bytes for a ${payload.length}-character payload`)
        .toBe(expectedText);
    }
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("keeps the recovery context projection byte-identical for eight snapshots", async () => {
    const fullInput = {
      issueId: "task-1", taskId: "task-1", retryReason: "issue_continuation_needed", source: "chat:slack",
      wakeReason: "assignment", workspaceWaitIssueId: "task-wait", workspaceReviewStageId: "stage-1",
      workspaceWaiterId: "waiter-1", handoffReason: "successful_run_missing_state", handoffRequired: true,
      handoffAttempt: 2, maxHandoffAttempts: 3, sourceRunId: "run-1", resumeFromRunId: "run-0",
      missingDisposition: "clear_next_step", providerQuotaRetryNotBefore: "2099-01-01T00:00:00Z",
      transientRetryNotBefore: 123, dispositionRepairAttempt: 1, dispositionRepairFingerprint: "fingerprint-1",
      legacyDispositionEpisode: { id: "episode-1", attempt: 1, maxAttempts: 2 }, reviewPathRecoveryAttempt: 2,
      reviewPathConsumedRef: "ref-1", interactionId: "interaction-1", approvalId: "approval-1",
      clearReason: "resolved", monitorAttemptCount: 4, wakeCommentIds: ["comment-a", "comment-b"],
      wakeCommentId: "comment-a", commentId: "comment-a", externalChatContinuation: true,
      paperclipWake: { externalInteractionContinuation: true, prompt: "dropped prompt" },
      paperclipWorkspace: { mode: "shared_workspace", cwd: "/tmp/work" },
      strandedSucceededAttempt: 1, strandedSucceededMaxAttempts: 3, strandedSucceededSourceRunId: "run-source",
      prompt: "not kept", executionContinuation: { huge: "not kept" },
    };
    const { prompt: _p, executionContinuation: _e, ...fullExpected } = fullInput;
    const cases: Array<{ name: string; input: unknown; expected: unknown }> = [
      {
        name: "all kept keys plus dropped keys and both sub-projections",
        input: fullInput,
        expected: {
          ...fullExpected,
          paperclipWake: { externalInteractionContinuation: true },
          paperclipWorkspace: { mode: "shared_workspace" },
        },
      },
      {
        name: "kept keys present with JSON null, including both sub-projection keys",
        input: {
          issueId: "task-2", taskId: null, source: null, wakeCommentIds: null,
          paperclipWake: null, paperclipWorkspace: null, droppedNull: null,
        },
        expected: {
          issueId: "task-2", taskId: null, source: null, wakeCommentIds: null,
          paperclipWake: { externalInteractionContinuation: null },
          paperclipWorkspace: { mode: null },
        },
      },
      {
        name: "absent keys are omitted",
        input: { issueId: "task-3", droppedUnkeptKey: "value" },
        expected: { issueId: "task-3" },
      },
      {
        name: "non-object array snapshot becomes an empty object",
        input: [{ issueId: "task-4" }, "text"],
        expected: {},
      },
      {
        name: "non-object scalar snapshot becomes an empty object",
        input: "scalar-context",
        expected: {},
      },
      {
        name: "non-object numeric snapshot becomes an empty object",
        input: 42,
        expected: {},
      },
      {
        name: "sub-projections keep false and null and drop extra fields",
        input: {
          issueId: "task-7",
          paperclipWake: { externalInteractionContinuation: false, extra: "drop" },
          paperclipWorkspace: { mode: null, extra: "drop" },
        },
        expected: {
          issueId: "task-7",
          paperclipWake: { externalInteractionContinuation: false },
          paperclipWorkspace: { mode: null },
        },
      },
      {
        name: "null snapshot stays null",
        input: null,
        expected: null,
      },
    ];
    expect(cases).toHaveLength(8);
    for (const testCase of cases) {
      const [run] = await db.insert(heartbeatRuns).values({
        companyId,
        agentId,
        status: "succeeded",
        contextSnapshot: testCase.input as Record<string, unknown> | null,
      }).returning();
      const projected = await captureContextTextRead(run.id);
      const expectedText = await expectedCanonicalText(testCase.expected);
      expect(projected.context, `${testCase.name}: parsed projection`).toEqual(testCase.expected);
      expect(projected.text, `${testCase.name}: canonical projection bytes`).toBe(expectedText);
      const [alternative] = await db.$client.unsafe(
        `select (${alternativeContextProjectionSql})::text as text from heartbeat_runs where id = $1`,
        [run.id],
      );
      expect(alternative?.text ?? null, `${testCase.name}: test-only key-list projection must match current output byte-for-byte`)
        .toBe(expectedText);
    }
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("test-only sketch: the key-list projection writes 0 temp blocks on the same 6 MB and 50 KB context rows", async () => {
    const task = await seedTask({ label: "Projection sketch", latest: "large", kind: "context" });
    const results: Record<string, Record<string, QueryMeasurement>> = {};
    for (const [name, runId] of [["6MB", task.largeRunId], ["50KB", task.smallRunId]] as const) {
      const current = await captureContextTextRead(runId);
      expect(current.captured.length).toBe(1);
      const currentMeasured = await measureCaptured(current.captured[0]!);
      const alternativeSql = `select (${alternativeContextProjectionSql})::text as text from heartbeat_runs where id = $1`;
      const alternativeMeasured = await measureCaptured({ query: alternativeSql, params: [runId] });
      const [alternative] = await db.$client.unsafe(alternativeSql, [runId]);
      expect(alternative?.text ?? null, `${name}: alternative projection output`).toBe(current.text ?? null);
      results[name] = { current: currentMeasured, alternative: alternativeMeasured };
    }
    console.log("projection-sketch-measurements", JSON.stringify(results));
    expect(results["6MB"]?.alternative.tempBlocksWritten, "alternative 6 MB temp blocks").toBe(0);
    expect(results["50KB"]?.alternative.tempBlocksWritten, "alternative 50 KB temp blocks").toBe(0);
    expect(results["6MB"]?.current.tempBlocksWritten, "current projection 6 MB temp blocks").toBeGreaterThan(0);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
