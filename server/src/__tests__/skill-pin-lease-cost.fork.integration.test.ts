// test-budget:allow-standalone-db: measures the pages of a skill deletion check against its own lease history.
import { randomBytes, randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  agents, companies, companySkills, companySkillVersions, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { companySkillService } from "../services/company-skills.js";

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("skill-pin-lease-cost-");
  db = createDb(database.connectionString);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});

it("blocks deletion on a released lease's resume marker without opening every settled lease", async () => {
  const companyId = randomUUID(), other = randomUUID(), agentId = randomUUID();
  const skillId = randomUUID(), version = randomUUID(), key = "company/library";
  await db.insert(companies).values([{ id: companyId, name: "Library", issuePrefix: "LIB" },
    { id: other, name: "Other", issuePrefix: "OTH" }]);
  await db.insert(agents).values({ id: agentId, companyId, name: "Reader" });
  await db.insert(companySkills).values({ id: skillId, companyId, key, name: "Library", slug: "library",
    markdown: "# Library", sourceType: "managed" });
  await db.insert(companySkillVersions).values({ id: version, companyId, companySkillId: skillId, revisionNumber: 1 });

  const history = 4_000;
  const metadata = JSON.stringify({ receipt: randomBytes(3_000).toString("base64") });
  await db.execute(sql`with settled as (
    insert into heartbeat_runs (company_id, agent_id, status, finished_at)
    select ${companyId}, ${agentId}, 'succeeded', now() from generate_series(1, ${history}::int)
    returning id, company_id
  )
  insert into environment_leases (company_id, heartbeat_run_id, status, cleanup_status, released_at, metadata)
  select company_id, id, 'released', 'success', now(), ${metadata}::jsonb from settled`);

  // Except for the one condition under test, each run is finished and settled.
  const expected: string[] = [];
  const ended = new Date(0), future = new Date("2100-01-01");
  async function run(keep: boolean, fields: Partial<typeof heartbeatRuns.$inferInsert> = {}, pin = randomUUID()) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "failed", finishedAt: ended,
      contextSnapshot: { skillVersions: { [key]: pin } }, ...fields });
    if (keep) expected.push(id);
    return id;
  }
  await run(true, { status: "running" });
  await run(true, { finishedAt: null });
  await run(true, { controllerLeaseExpiresAt: future });
  await run(false, { controllerLeaseExpiresAt: ended });
  for (const status of ["queued", "scheduled_retry"]) {
    await run(false, { status, finishedAt: null, contextSnapshot: null });
    await run(true, { status, finishedAt: null });
  }

  const blocked = { phase: "terminal_failure", recoveryState: "blocked" };
  async function finalization(keep: boolean, fields: Partial<typeof nativeRunFinalizations.$inferInsert>, resume?: string) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Recovery" });
    const runId = await run(keep, { nativeIssueId: issueId, runtimeMode: "native" });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", ...fields });
    if (resume) await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, status: resume,
      kind: "active_run_watchdog", cause: "native_session_interrupted", nextAction: "Resume", fingerprint: runId,
      wakePolicy: { kind: "resume_native_run", runId } });
  }
  await finalization(true, { phase: "observed" });
  await finalization(true, { leaseOwner: "worker" });
  await finalization(true, { recoveryState: "pending" });
  await finalization(false, {});
  await finalization(false, blocked);
  await finalization(true, { ...blocked, nextAttemptAt: future });
  await finalization(true, { ...blocked, leaseOwner: "worker" });
  await finalization(true, blocked, "active");
  await finalization(true, blocked, "escalated");
  await finalization(false, blocked, "resolved");

  const released = { companyId, status: "released", cleanupStatus: "success", releasedAt: ended };
  const reused = { companyId, status: "retained", leasePolicy: "reuse_by_environment", cleanupStatus: "success" };
  // Only this run pins the version being deleted. JSON null still means the key exists.
  const exporting = await run(true, {}, version);
  const duplicate = await run(true);
  await db.insert(environmentLeases).values([
    { ...released, heartbeatRunId: exporting, metadata: { nativeWorkspaceExportResume: null } },
    { ...released, heartbeatRunId: await run(true), status: "pending_cleanup" },
    { ...released, heartbeatRunId: await run(true), cleanupStatus: "failed" },
    { companyId, heartbeatRunId: await run(true), status: "active" },
    { ...reused, heartbeatRunId: await run(false) },
    { ...reused, heartbeatRunId: await run(true), cleanupStatus: null },
    { ...released, heartbeatRunId: await run(false), companyId: other, cleanupStatus: "failed" },
    { ...released, heartbeatRunId: duplicate, cleanupStatus: "failed" },
    { ...released, heartbeatRunId: duplicate, status: "pending_cleanup" },
  ]);
  await db.execute(sql`analyze heartbeat_runs`);
  await db.execute(sql`analyze environment_leases`);

  const reads: Array<{ query: string; params: unknown[] }> = [];
  db.$client.options.debug = (_connection, query, params) => {
    if (query.includes("nativeWorkspaceExportResume")) reads.push({ query, params: [...params] });
  };
  await expect(companySkillService(db).deleteSkill(companyId, skillId)).rejects.toThrow("active or recovering run");
  db.$client.options.debug = false;
  expect(reads).toHaveLength(1);
  const { query, params } = reads[0]!;
  // Compare every projected value with the unindexed path in the same snapshot.
  await db.$client.begin("isolation level repeatable read", async tx => {
    const rows = () => tx.unsafe(`${query} order by 1`, params as never[]).values();
    const actual = await rows();
    expect(actual.map(row => row[0])).toEqual(expected.sort());
    const [explain] = await tx.unsafe(`explain (analyze, buffers, format json) ${query}`, params as never[]);
    await tx`set local enable_indexscan = off`;
    await tx`set local enable_bitmapscan = off`;
    expect(await rows()).toEqual(actual);
    const [{ Plan: plan }] = explain!["QUERY PLAN"] as [{ Plan: Record<string, number> }];
    // Opening the out-of-line receipt on every old lease costs several pages per lease.
    expect(plan["Shared Hit Blocks"]! + plan["Shared Read Blocks"]!).toBeLessThan(history);
  });
}, 60_000);
