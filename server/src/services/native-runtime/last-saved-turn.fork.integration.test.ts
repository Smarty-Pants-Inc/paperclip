import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan } from "../../__tests__/helpers/query-plan.js";
import { turnBeforeWantsALook } from "./last-saved-turn.fork.js";

describe("the turn before a possible recovery", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), peer = randomUUID(), foreign = randomUUID();
  const start = new Date("2026-01-02T12:00Z"), late = new Date("2026-01-03T12:00Z");
  const pin = { lastSavedTurn: { savedRunId: "malformed" } };
  const cancelled = { companyId, agentId, status: "cancelled", startedAt: start, createdAt: start, runnerProfileJson: pin };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("turn-before-recovery-");
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    await db.execute(sql`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`);
    await db.insert(companies).values([{ id: companyId, name: "Here", issuePrefix: "HER" }, { id: foreign, name: "There", issuePrefix: "THR" }]);
    await db.insert(agents).values([agentId, peer].map(id => ({ companyId, id, name: id })));
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function task() {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Resume" });
    await db.insert(heartbeatRuns).values({ ...cancelled, id: runId, issueId, startedAt: late, status: "running" });
    return { companyId, agentId, issueId, runId };
  }

  it("checks just the last started run, breaking ties by creation time then ID, excluding this start and other scopes", async () => {
    const input = await task(), { issueId } = input;
    expect(await turnBeforeWantsALook(db, input)).toBe(false);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, issue_id, status, started_at, created_at)
      select ${companyId}, ${agentId}, ${issueId}, 'failed', '2026-01-01', '2026-01-03' from generate_series(1,128)`);
    await db.execute(sql`insert into issues (company_id, title) select ${companyId}, 'Other' from generate_series(1,4096)`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, issue_id, status, started_at)
      select company_id, ${agentId}, id, 'failed', now() from issues where id <> ${issueId}`);
    const [smaller, winner, earlier] = [randomUUID(), randomUUID(), randomUUID()].sort() as [string, string, string];
    const imported = randomUUID();
    await db.insert(heartbeatRuns).values([
      { ...cancelled, id: winner, issueId }, { ...cancelled, id: smaller, issueId, status: "failed" },
      { ...cancelled, id: earlier, issueId, createdAt: new Date(start.getTime() - 1), status: "failed" },
      { ...cancelled, issueId, startedAt: null, createdAt: late, status: "failed" },
      { ...cancelled, issueId, startedAt: late, agentId: peer, status: "failed" },
      { ...cancelled, id: imported, companyId: foreign, nativeIssueId: issueId, startedAt: late, status: "failed" },
    ]);
    await db.update(heartbeatRuns).set({ issueId }).where(eq(heartbeatRuns.id, imported));
    await db.execute(sql`analyze heartbeat_runs`);
    const { result, queries } = await captureClientQueries(db, () => turnBeforeWantsALook(db, input));
    expect(result).toBe(true);
    expect(queries).toHaveLength(1);
    const read = queries[0]!;
    const [row] = await db.$client.unsafe(`explain (analyze, verbose, format json) ${read.query}`, read.params as never[]);
    const plan = (row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan;
    const profiles = flattenRawPlan(plan).filter(node => String(node.Output).includes("runner_profile_json"));
    expect(profiles.length).toBeGreaterThan(0);
    for (const node of profiles) expect(Number(node["Actual Rows"]) * Number(node["Actual Loops"])).toBe(1);
    for (const tree of [plan, await explainGenericPlanTree(db, read)]) {
      const scans = flattenRawPlan(tree).filter(node => node["Relation Name"] === "heartbeat_runs");
      const examined = scans.reduce((sum, node) => sum + Number(node["Actual Loops"]) *
        (Number(node["Actual Rows"]) + Number(node["Rows Removed by Filter"] ?? 0)), 0);
      expect(examined).toBeLessThan(150);
    }
  });

  it.each([[null, false], [{}, false], [{ lastSavedTurn: null }, true]] as const)("uses key presence on cancelled runs with profile %j", async (runnerProfileJson, expected) => {
    const input = await task();
    await db.insert(heartbeatRuns).values({ ...cancelled, issueId: input.issueId, runnerProfileJson });
    expect(await turnBeforeWantsALook(db, input)).toBe(expected);
  });

  it.each(["turn.accepted", "provider.event"])("looks through a failed step back only before dispatch and %s", async eventType => {
    const input = await task(), runId = randomUUID(), lostRunId = randomUUID();
    const lastSavedTurn = { schema: "paperclip.last-saved-turn.v1", sandbox: "restarted", savedRunId: randomUUID(),
      lostRunId, missingRunIds: [lostRunId], answers: 0 };
    await db.insert(heartbeatRuns).values({ ...cancelled, id: runId, issueId: input.issueId, status: "failed", runtimeMode: "native", runnerProfileJson: { lastSavedTurn } });
    expect(await turnBeforeWantsALook(db, input)).toBe(true);
    await db.update(heartbeatRuns).set({ resultJson: { firstTurnDispatchCommitted: true } }).where(eq(heartbeatRuns.id, runId));
    expect(await turnBeforeWantsALook(db, input)).toBe(false);
    await db.update(heartbeatRuns).set({ resultJson: null }).where(eq(heartbeatRuns.id, runId));
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1, eventType: "turn.failed",
      payload: { error: { code: "notification_transport_failed" } } });
    expect(await turnBeforeWantsALook(db, input)).toBe(true);
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 2, eventType });
    expect(await turnBeforeWantsALook(db, input)).toBe(false);
  });

  it("checks refusal evidence on the winner even without cancellation, but not after work", async () => {
    const input = await task(), runId = randomUUID();
    await db.insert(heartbeatRuns).values({ ...cancelled, id: runId, issueId: input.issueId, status: "failed" });
    expect(await turnBeforeWantsALook(db, input)).toBe(false);
    const refused = { companyId, agentId, runId, eventType: "turn.failed", payload: { error: { why: "seal_before_provider_request" } } };
    await db.insert(heartbeatRunEvents).values({ ...refused, companyId: foreign, seq: 1 });
    expect(await turnBeforeWantsALook(db, input)).toBe(false);
    await db.insert(heartbeatRunEvents).values({ ...refused, seq: 2 });
    expect(await turnBeforeWantsALook(db, input)).toBe(true);
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, eventType: "tool.started", seq: 3 });
    expect(await turnBeforeWantsALook(db, input)).toBe(false);
  });
});
