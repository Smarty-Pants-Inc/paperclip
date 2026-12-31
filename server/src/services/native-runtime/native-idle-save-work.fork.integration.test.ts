// test-budget:allow-standalone-db: counts the pages that single statements read.
import { randomUUID } from "node:crypto";
import { and, eq, gte, inArray, or, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues,
  nativeHarnessBackups, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { ensureNativeCompletionContract } from "./completion-contracts.js";
import { keepTurnEndNativeHarnessBackup, nativeHarnessBackupOwner, readTurnEndNativeHarnessBackup } from "./native-harness-backup-storage.js";
import type { NativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";
import { hasWorkSinceIdleSave } from "./native-idle-turn-launch.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";

const support = await getEmbeddedPostgresTestSupport();

// A conversation that slept is started again on its saved copy only if it did no work since that copy. The question is asked
// while the run's ownership row is held, so it must cost the conversation's own runs and not the whole company's events.
describe.skipIf(!support.supported)("work since a conversation's idle save", () => {
  type Statement = { query: string; params: unknown[] };
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let sent: Statement[] = [];
  const hour = 3_600_000, savedAt = new Date(Date.now() - 21 * hour);

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("idle-save-work-");
    db = createDb(database.connectionString, { maxConnections: 1 });
    db.$client.options.debug = (_connection, query, params) => { sent.push({ query, params: [...params] }); };
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), otherIssueId = randomUUID();
    const sessionId = randomUUID(), runnerInstanceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Idle save", issuePrefix: `I${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Agent", role: "engineer", adapterType: "process" });
    await db.insert(issues).values([issueId, otherIssueId].map(id => ({ id, companyId, title: "Task" })));
    // The part of a saved copy's stamp that the question reads.
    const stamp = { normalizedSessionId: sessionId, runnerInstanceId, completedAt: savedAt.toISOString() } as NativeHarnessBackupStamp;
    /** A finished run, last touched at `touchedAt`. */
    const run = async (touchedAt: Date, own: Partial<typeof heartbeatRuns.$inferInsert> = {}) => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "succeeded", runtimeMode: "native", createdAt: new Date(savedAt.getTime() - 2 * hour),
        startedAt: new Date(savedAt.getTime() - 2 * hour), finishedAt: touchedAt, updatedAt: touchedAt, ...own });
      return id;
    };
    const event = (runId: string, createdAt: Date, own: Partial<typeof heartbeatRunEvents.$inferInsert> = {}) => db.insert(heartbeatRunEvents).values({
      companyId, runId, agentId, seq: Math.floor(Math.random() * 1e9), eventType: "item.started", createdAt, ...(own.sourceInstanceId ? { sourceSeq: 1 } : {}), ...own });
    return { companyId, agentId, issueId, otherIssueId, sessionId, runnerInstanceId, stamp, run, event, ask: () => hasWorkSinceIdleSave(db, { companyId, issueId }, stamp) };
  }

  it("reads the conversation's own runs, however much the rest of the company did since", async () => {
    const f = await seed(), now = new Date();
    const own = await f.run(savedAt, { nativeSessionId: f.sessionId, nativeIssueId: f.issueId, runnerInstanceId: f.runnerInstanceId });
    await f.event(own, new Date(savedAt.getTime() - 1_000), { sourceInstanceId: f.runnerInstanceId });
    const busy = Array.from({ length: 200 }, () => randomUUID());
    await db.insert(heartbeatRuns).values(busy.map(id => ({ id, companyId: f.companyId, agentId: f.agentId, status: "succeeded", runtimeMode: "native" as const,
      nativeSessionId: randomUUID(), nativeIssueId: f.otherIssueId, finishedAt: now, updatedAt: now })));
    // Another conversation of the same task worked since, too.
    const sameTask = await f.run(now, { nativeSessionId: randomUUID(), nativeIssueId: f.issueId });
    await db.execute(sql`insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, source_instance_id, source_seq, created_at, payload)
      select ${f.companyId}::uuid, r.id, ${f.agentId}::uuid, n, 'item.started', 'another-runner', n, ${now.toISOString()}::timestamptz, jsonb_build_object('text', repeat('x', 300))
      from generate_series(1, 300) n cross join unnest(${sql.param([...busy, sameTask])}::uuid[]) r(id)`);
    await db.execute(sql`analyze heartbeat_run_events`);
    await db.execute(sql`analyze heartbeat_runs`);
    const pages = async ({ query, params }: Statement) => {
      const [row] = await db.$client.unsafe(`explain (analyze, buffers, format json) ${query}`, params as never[]);
      const plan = (row!["QUERY PLAN"] as [{ Plan: Record<string, number> }])[0].Plan;
      return plan["Shared Hit Blocks"]! + plan["Shared Read Blocks"]!;
    };
    sent = [];
    expect(await f.ask()).toBe(false);
    const asked = sent.filter(({ query }) => query.includes("heartbeat_run_events"));
    expect(asked).toHaveLength(1);
    expect(await pages(asked[0]!)).toBeLessThan(40);
  }, 60_000);

  // The question as it was asked before: every event of the company since the save.
  const before = async (companyId: string, stamp: NativeHarnessBackupStamp) => (await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, heartbeatRunEvents.runId)).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRuns.companyId, companyId),
      or(eq(heartbeatRuns.nativeSessionId, stamp.normalizedSessionId), eq(heartbeatRunEvents.sourceInstanceId, stamp.runnerInstanceId)),
      inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES), gte(heartbeatRunEvents.createdAt, new Date(stamp.completedAt)))).limit(1)).length > 0;

  type Seeded = Awaited<ReturnType<typeof seed>>;
  const after = (ms: number) => new Date(savedAt.getTime() + ms);

  it("allows the turn's backup at close but refuses to keep it if its Runner worked again without a session binding", async () => {
    const f = await seed();
    const { companyId, issueId, agentId } = f;
    const { row: contract } = await ensureNativeCompletionContract({
      db, companyId, issue: { id: issueId, title: "Task", description: null }, actorId: agentId,
    });
    const runId = await f.run(savedAt, { nativeIssueId: issueId, nativeSessionId: f.sessionId,
      runnerInstanceId: f.runnerInstanceId, completionContractId: contract.id });
    await f.event(runId, after(-2), { seq: 1, eventType: "turn.submitted" });
    await f.event(runId, after(-1), { seq: 2, eventType: "turn.completed" });
    const resultId = randomUUID(), bootId = randomUUID();
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contract.id,
      serverFingerprint: "result", schemaStatus: "accepted", resultJson: {}, canonicalSha256: "result" });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", resultId, controllerBootId: bootId });
    const owner = await nativeHarnessBackupOwner(db, { companyId, issueId, runId, bootId });
    const leaseId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, providerLeaseId });
    const scopeDigest = "a".repeat(64), manifestSha256 = `sha256:${"b".repeat(64)}`;
    const stored = { id: randomUUID(), companyId, scopeDigest, manifestSha256, objectKey: "turn", byteSize: 1 };
    await db.insert(nativeHarnessBackups).values({ id: stored.id, companyId, issueId, runId, scopeDigest, manifestSha256,
      status: "current", reference: {}, createdAt: savedAt });
    const stamp: NativeHarnessBackupStamp = { ...f.stamp, schema: "paperclip.native-harness-backup-stamp.v2",
      sessionScopeSha256: scopeDigest, manifestSha256, sourceProviderLeaseId: providerLeaseId, authorizedProviderLeaseId: providerLeaseId };
    const close = { db, leaseId, currentRunId: runId, since: after(-hour), backup: { owner, stored, runId, folderSha256: "c".repeat(64) },
      stampFor: (authorizedProviderLeaseId: string) => ({ ...stamp, authorizedProviderLeaseId }) };

    expect(await readTurnEndNativeHarnessBackup(close)).toEqual(stamp);
    // The close compares the files between these two transactions. The second must check for newer work again.
    await f.event(await f.run(after(1), { issueId }), after(1), { sourceInstanceId: f.runnerInstanceId });
    expect(await keepTurnEndNativeHarnessBackup({ ...close, comparedAt: after(2), journal: {
      sha256: "d".repeat(64), lastControllerCommandSeq: 2, compactedThroughControllerSeq: 0,
      processedCommands: {}, processedCommandFingerprints: {},
    } })).toBe("later_work");
  });

  const cases: Array<[string, boolean, (f: Seeded) => Promise<unknown>]> = [
    ["nothing at all", false, async () => undefined],
    ["work of its session before the save only", false, async f => f.event(await f.run(after(0), { nativeSessionId: f.sessionId }), after(-1))],
    ["work of its session at the very moment of the save", true, async f => f.event(await f.run(after(0), { nativeSessionId: f.sessionId }), after(0))],
    ["work of its session after the save", true, async f => f.event(await f.run(after(hour), { nativeSessionId: f.sessionId, nativeIssueId: f.issueId }), after(hour))],
    ["work after the save in a run that still goes", true, async f => f.event(await f.run(after(hour), { nativeSessionId: f.sessionId, status: "running", finishedAt: null }), after(hour))],
    ["work after the save, its run touched by a server whose clock is half an hour behind", true,
      async f => f.event(await f.run(after(-hour / 2), { nativeSessionId: f.sessionId }), after(1))],
    ["work of its Runner in a run of the task that lost its session", true,
      async f => f.event(await f.run(after(hour), { nativeIssueId: f.issueId }), after(hour), { sourceInstanceId: f.runnerInstanceId })],
    ["the same, in a run that names the task by its other column only", true,
      async f => f.event(await f.run(after(hour), { issueId: f.issueId }), after(hour), { sourceInstanceId: f.runnerInstanceId })],
    ["work of another Runner and session on the same task", false,
      async f => f.event(await f.run(after(hour), { nativeIssueId: f.issueId, nativeSessionId: randomUUID() }), after(hour), { sourceInstanceId: "another-runner" })],
    ["only an event of its session that is no work", false,
      async f => f.event(await f.run(after(hour), { nativeSessionId: f.sessionId }), after(hour), { eventType: "native.process_start_requested" })],
  ];
  it.each(cases)("answers as before: %s", async (_title, expected, arrange) => {
    const f = await seed(), other = await seed();
    await arrange(f);
    // The same in another company never counts.
    await other.event(await other.run(after(hour), { nativeSessionId: f.sessionId, nativeIssueId: other.issueId }), after(hour), { sourceInstanceId: f.runnerInstanceId });
    expect(await before(f.companyId, f.stamp)).toBe(expected);
    expect(await f.ask()).toBe(expected);
  });
});
