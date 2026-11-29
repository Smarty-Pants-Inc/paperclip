import { randomUUID } from "node:crypto";
import { and, desc, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { heldTaskRetryRefusals } from "./task-retry-eligibility.js";

const support = await getEmbeddedPostgresTestSupport();

// The independent OR oracle preserves the pre-optimization query. Exercise the
// real database and compare every possible source, not mocked query results.
describe.skipIf(!support.supported)("held Retry latest-run equivalence", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("held-retry-latest-equivalence-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values([
      { id: companyId, name: "Latest candidate", issuePrefix: `L${companyId.slice(0, 7)}` },
      { id: foreignId, name: "Other company", issuePrefix: `L${foreignId.slice(0, 7)}` },
    ]);
    await db.insert(agents).values([
      { id: agentId, companyId, name: "Worker", adapterType: "process" },
      { id: foreignAgentId, companyId: foreignId, name: "Other", adapterType: "process" },
    ]);
    await db.insert(issues).values({ id: issueA, companyId, title: "Latest candidate" });
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  const companyId = randomUUID(), foreignId = randomUUID(), agentId = randomUUID(), foreignAgentId = randomUUID();
  const issueA = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
  const issueB = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
  type Candidate = {
    issue?: boolean; native?: boolean; context?: string; foreign?: boolean;
    time?: number; status?: string; code?: string | null; started?: boolean; id?: string;
  };
  const cases: { name: string; payload?: string; runs: Candidate[]; winner: number | null }[] = [
    { name: "issue_id alone", runs: [{ issue: true }], winner: 0 },
    { name: "native_issue_id alone", runs: [{ native: true }], winner: 0 },
    { name: "context issueId alone", runs: [{ context: issueA }], winner: 0 },
    { name: "newer native beats issue", runs: [{ issue: true }, { native: true, time: 2 }], winner: 1 },
    { name: "newer JSON beats native", runs: [{ native: true }, { context: issueA, time: 2 }], winner: 1 },
    { name: "newer issue beats JSON", runs: [{ context: issueA }, { issue: true, time: 2 }], winner: 1 },
    { name: "cross-arm timestamp tie uses descending UUID", runs: [
      { issue: true, id: "00000000-0000-0000-0000-000000000001" },
      { native: true, id: "ffffffff-ffff-ffff-ffff-ffffffffffff" }], winner: 1 },
    { name: "within-arm timestamp tie uses descending UUID", runs: [
      { issue: true, id: "ffffffff-ffff-ffff-ffff-ffffffffffff" },
      { issue: true, id: "00000000-0000-0000-0000-000000000001" }], winner: 0 },
    ...["native", "context"].map(arm => ({
      name: `${arm}: within-arm timestamp tie uses descending UUID`, runs: [
        { [arm]: arm === "context" ? issueA : true, id: "ffffffff-ffff-ffff-ffff-ffffffffffff" },
        { [arm]: arm === "context" ? issueA : true, id: "00000000-0000-0000-0000-000000000001" },
      ] as Candidate[], winner: 0,
    })),
    { name: "one run matches all arms", runs: [{ issue: true, native: true, context: issueA }], winner: 0 },
    { name: "context disagrees with UUID origins", runs: [{ issue: true, context: issueB }], winner: 0 },
    { name: "UUID origins disagree with context", runs: [{ context: issueA }], winner: 0 },
    { name: "legacy non-UUID uses JSON without a cast error", payload: "legacy-task-52",
      runs: [{ issue: true }, { context: "legacy-task-52", time: 2 }], winner: 1 },
    { name: "uppercase UUID must not match UUID columns", payload: issueA.toUpperCase(),
      runs: [{ issue: true, native: true }], winner: null },
    { name: "uppercase UUID may match JSON exactly", payload: issueA.toUpperCase(),
      runs: [{ issue: true, time: 2 }, { context: issueA.toUpperCase() }], winner: 1 },
    { name: "unhyphenated UUID must not match UUID columns", payload: issueA.replaceAll("-", ""),
      runs: [{ issue: true, native: true }], winner: null },
    { name: "empty legacy issueId", payload: "", runs: [{ context: "" }], winner: 0 },
    { name: "another company never matches", runs: [{ issue: true },
      { issue: true, native: true, context: issueA, foreign: true, time: 2 }], winner: 0 },
    { name: "no matching run", runs: [{}], winner: null },
    ...["issue", "native", "context"].flatMap(arm =>
      ["recovery_no_longer_needed", "issue_closed_before_start", "issue_execution_lock_changed"].map(code => ({
        name: `${arm}: exclude never-started cancelled ${code} before LIMIT`,
        runs: [
          { [arm]: arm === "context" ? issueA : true },
          { [arm]: arm === "context" ? issueA : true, time: 2, status: "cancelled", code },
        ] as Candidate[], winner: 0,
      }))),
    { name: "cancelled started superseded attempt still counts", runs: [{ issue: true },
      { native: true, time: 2, status: "cancelled", code: "issue_execution_lock_changed", started: true }], winner: 1 },
    { name: "cancelled null error still counts", runs: [{ issue: true },
      { context: issueA, time: 2, status: "cancelled", code: null }], winner: 1 },
    { name: "never-started failed attempt still counts", runs: [{ issue: true },
      { native: true, time: 2, status: "failed", code: "issue_closed_before_start" }], winner: 1 },
    { name: "cancelled unrelated error still counts", runs: [{ issue: true },
      { native: true, time: 2, status: "cancelled", code: "cancelled_by_operator" }], winner: 1 },
  ];

  async function originalRows(companyId: string, payload: string) {
    const issueId = sql<string>`${agentWakeupRequests.payload}->>'issueId'`;
    return db.selectDistinctOn([issueId], { issueId,
      sourceRunId: sql<string | null>`${agentWakeupRequests.payload}#>>'{taskRetry,sourceRunId}'`,
      reason: sql<string | null>`${agentWakeupRequests.payload}#>>'{executionWait,reason}'`,
      latestRunId: sql<string | null>`(select latest.id::text from ${heartbeatRuns} latest
        where latest.company_id = ${companyId} and (latest.issue_id::text = ${agentWakeupRequests.payload}->>'issueId'
          or latest.native_issue_id::text = ${agentWakeupRequests.payload}->>'issueId'
          or latest.context_snapshot->>'issueId' = ${agentWakeupRequests.payload}->>'issueId')
          and not (latest.status = 'cancelled' and latest.started_at is null
            and coalesce(latest.error_code, '') in ('recovery_no_longer_needed', 'issue_closed_before_start', 'issue_execution_lock_changed'))
        order by latest.created_at desc, latest.id desc limit 1)` })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.status, "deferred_issue_execution"),
        isNull(agentWakeupRequests.runId), inArray(issueId, [payload]),
        sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' is not null`))
      .orderBy(issueId, desc(agentWakeupRequests.requestedAt));
  }

  it.each(cases)("$name", async row => {
    await db.delete(agentWakeupRequests);
    await db.delete(heartbeatRuns);
    const ids = row.runs.map(run => run.id ?? randomUUID());
    for (const [index, run] of row.runs.entries()) {
      const owner = run.foreign ? foreignId : companyId;
      await db.insert(heartbeatRuns).values({ id: ids[index], companyId: owner,
        agentId: run.foreign ? foreignAgentId : agentId, scopeKind: "issue",
        issueId: run.issue ? issueA : null,
        nativeIssueId: run.native ? issueA : null,
        contextSnapshot: { ...(run.context !== undefined ? { issueId: run.context } : {}) },
        createdAt: new Date(Date.UTC(2026, 0, 1, 0, 0, run.time ?? 1)), status: run.status ?? "failed",
        errorCode: run.code ?? null, startedAt: run.started ? new Date(Date.UTC(2026, 0, 1)) : null });
      // INSERT's privacy trigger fills issue_id from native/JSON identity. An
      // issue-scoped historical row can have no privacy binding; clear that
      // derived value so each arm really is exercised alone.
      const [persisted] = await db.update(heartbeatRuns).set({ issueId: run.issue ? issueA : null })
        .where(eq(heartbeatRuns.id, ids[index])).returning();
      expect(persisted).toMatchObject({ issueId: run.issue ? issueA : null,
        nativeIssueId: run.native ? issueA : null,
        contextSnapshot: run.context === undefined ? {} : { issueId: run.context } });
    }
    const payload = row.payload ?? issueA;
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand",
      reason: "task_retry", status: "deferred_issue_execution", payload: {} }).returning();
    // Trying every candidate as the saved source makes a wrong winner observable
    // even though the service returns refusals rather than run IDs.
    for (const sourceRunId of [...ids, randomUUID()]) {
      await db.update(agentWakeupRequests).set({ payload: { issueId: payload, taskRetry: { sourceRunId },
        executionWait: { reason: "process_running" } } }).where(eq(agentWakeupRequests.id, wake.id));
      const oldRows = await originalRows(companyId, payload);
      expect(oldRows).toHaveLength(1);
      expect(oldRows[0].latestRunId).toBe(row.winner === null ? null : ids[row.winner]);
      const expected = new Map(oldRows.flatMap(old => old.sourceRunId === old.latestRunId
        ? [[old.issueId, old.reason!] as const] : []));
      let newRows: unknown[] = [];
      // Record the real SELECT's rows before the service projects them into a
      // Map. Only the fluent transport is wrapped; PostgreSQL executes its SQL.
      const recordingDb = {
        selectDistinctOn(on: SQL[], fields: { issueId: SQL<string>; sourceRunId: SQL<string | null>;
          reason: SQL<string | null>; latestRunId: SQL<string | null> }) {
          return { from: (table: typeof agentWakeupRequests) => ({ where: (condition: SQL) => ({
            orderBy: (...ordering: SQL[]) => db.selectDistinctOn(on, fields).from(table).where(condition)
              .orderBy(...ordering).then(rows => { newRows = rows; return rows; }),
          }) }) };
        },
      } as unknown as Parameters<typeof heldTaskRetryRefusals>[0];
      expect(await heldTaskRetryRefusals(recordingDb, companyId, [payload])).toEqual(expected);
      expect(newRows).toEqual(oldRows);
    }
  });
});
