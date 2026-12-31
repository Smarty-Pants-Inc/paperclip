import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, companies, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues,
  nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan } from "../../__tests__/helpers/query-plan.js";
import { crashedTurn, goOnFromCrashedTurn, turnBeforeWantsALook } from "./last-saved-turn.fork.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";

describe("the turn before a possible recovery", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), peer = randomUUID(), foreign = randomUUID();
  const start = new Date("2026-01-02T12:00Z"), late = new Date("2026-01-03T12:00Z");
  const pin = { lastSavedTurn: { savedRunId: "malformed" } };
  const cancelled = { companyId, agentId, status: "cancelled", startedAt: start, createdAt: start, runnerProfileJson: pin };

  // These cases need a history writer that can go back (conversationsGoBack).
  beforeEach(() => { vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "1"); });
  afterEach(() => { vi.unstubAllEnvs(); });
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
    return { companyId, agentId, issueId, runId, providerLeaseId: null };
  }

  async function refusal() {
    const { issueId, runId } = await task(), saved = randomUUID(), failed = randomUUID(), person = randomUUID(), session = randomUUID();
    const common = { companyId, agentId, issueId, responsibleUserId: person, runtimeMode: "native", driverKind: "pi_rpc",
      nativeIssueId: issueId, nativeSessionId: session, contextSnapshot: { issueId, conversationSessionGeneration: 0 } };
    await db.update(issues).set({ assigneeAgentId: agentId }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ ...common, runnerProfileJson: {} }).where(eq(heartbeatRuns.id, runId));
    const before = new Date(start.getTime() - 2000);
    await db.insert(heartbeatRuns).values([
      { ...common, id: saved, status: "succeeded", createdAt: before, startedAt: before, runnerProfileJson: { sessionCheckpoint: {
        sessionId: "session", providerSessionId: "thread", identity: { companyId, agentId, issueId, sessionId: session, runId: saved } } } },
      { ...common, id: failed, status: "failed", createdAt: start, startedAt: start, processStartedAt: before,
        contextSnapshot: { ...common.contextSnapshot, requireSameSession: true }, errorCode: "native_checkpoint_resume_refused" },
    ]);
    await db.insert(nativeRunFinalizations).values([{ companyId, issueId, runId: saved, phase: "committed" },
      { companyId, issueId, runId: failed, phase: "terminal_failure", failureCode: "native_checkpoint_resume_refused" }]);
    await db.insert(nativeRunnerCheckpoints).values({ companyId, issueId, runId: saved, part: "header", material: {} });
    await db.insert(nativeHarnessBackups).values({ companyId, issueId, runId: saved, status: "current", manifestSha256: randomUUID(), scopeDigest: randomUUID(), reference: {} });
    await db.insert(agentTaskSessions).values({ companyId, agentId, taskKey: issueId, adapterType: "paperclip_runner", lastRunId: saved, sessionParamsJson: { sessionId: session } });
    const select = (includeProgressBarrier = false) => findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId: session,
      currentRunId: runId, beforeCreatedAt: late, includeProgressBarrier });
    return { saved, failed, select, issueId, runId, common };
  }

  it("admission and controller recovery agree, but a late receipt, a live owner or another reader stops both", async () => {
    const { select, saved, failed, runId, common, issueId } = await refusal();
    const sources = async () => [(await select())?.id, (await select(true))?.id];
    expect(await sources()).toEqual([saved, saved]);
    const blocked = [undefined, failed];
    for (const eventType of ["turn.submitted", "turn.accepted", "turn.started", "provider.event", "provider.rpc_result", "tool.execution.started", "semantic_tool.input", "item.completed"]) {
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: failed, seq: 1, eventType });
      expect(await sources(), eventType).toEqual(blocked);
      await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, failed));
    }
    await db.update(nativeRunFinalizations).set({ leaseOwner: "still held" }).where(eq(nativeRunFinalizations.runId, failed));
    expect(await sources()).toEqual(blocked);
    await db.update(nativeRunFinalizations).set({ leaseOwner: null }).where(eq(nativeRunFinalizations.runId, failed));
    await db.update(agentTaskSessions).set({ lastRunId: failed }).where(eq(agentTaskSessions.taskKey, issueId));
    expect(await sources()).toEqual(blocked);
    await db.update(agentTaskSessions).set({ lastRunId: saved }).where(eq(agentTaskSessions.taskKey, issueId));
    expect(await sources()).toEqual([saved, saved]);
    for (const change of [{ responsibleUserId: randomUUID() }, { contextSnapshot: { ...common.contextSnapshot, conversationSessionGeneration: 1 } },
      { contextSnapshot: { ...common.contextSnapshot, forceFreshSession: true } }]) {
      await db.update(heartbeatRuns).set({ ...common, ...change }).where(eq(heartbeatRuns.id, runId));
      expect(await sources()).toEqual(blocked);
    }
  });

  it("pins an unconfirmed submission only after restart and refuses the pin on late acceptance", async () => {
    const { select, common, saved, failed, runId, issueId } = await refusal();
    const session = { companyId, agentId, issueId, runId, sessionId: common.nativeSessionId }, providerLeaseId = randomUUID();
    await db.update(heartbeatRuns).set({ errorCode: "runner_harness_state_mismatch", contextSnapshot: common.contextSnapshot,
      resultJson: { firstTurnDispatchCommitted: true } }).where(eq(heartbeatRuns.id, failed));
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: failed, seq: 1, eventType: "turn.submitted", createdAt: start });
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: failed, providerLeaseId, status: "released" });
    type Input = Parameters<typeof crashedTurn>[1];
    const look = (restarted: boolean) => crashedTurn(db, { ...session, context: common.contextSnapshot,
      lease: { providerLeaseId } as Input["lease"], environment: {} as Input["environment"],
      target: { kind: "remote", transport: "sandbox", remoteCwd: "/work", sandboxLeaseAcquisition: { providerLeaseId, outcome: "resumed" } },
      inspect: async () => ({ providerLeaseId, state: restarted ? "active" as const : "stopped" as const, files: "whole",
        ...(restarted ? { lastReboot: { at: late.toISOString(), observedAt: late.toISOString() } } : {}) }) });
    expect(await turnBeforeWantsALook(db, { ...session, providerLeaseId })).toBe(true);
    expect(await look(false)).toBeNull();
    expect(await select()).toBeNull();
    const back = await look(true);
    if (!back || typeof back === "string") throw new Error("missing saved turn");
    expect(back).toMatchObject({ savedRunId: saved, missingRunIds: [failed], retry: { failedRunId: failed } });
    expect(await goOnFromCrashedTurn(db, session, back)).toBe(true);
    expect((await select())?.id).toBe(saved);
    expect((await select(true))?.id).toBe(saved);
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: failed, seq: 2, eventType: "turn.accepted" });
    expect(await select()).toBeNull();
    expect((await select(true))?.id).not.toBe(saved);
  });

  it("a refused start does not let an older save stand in for a turn that worked but was not saved", async () => {
    const { select, common } = await refusal();
    const id = randomUUID(), between = new Date(start.getTime() - 1000);
    await db.insert(heartbeatRuns).values({ ...common, id, status: "failed", startedAt: between, createdAt: between });
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: id, seq: 1, eventType: "turn.started" });
    expect(await select()).toBeNull();
    // The start that fell before its turn is passed over. What stands in the way is the turn that worked, never the older save.
    expect((await select(true))?.id).toBe(id);
  });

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
    // It had chosen its conversation: one that was stopped before that is looked at in any case.
    await db.insert(heartbeatRuns).values({ ...cancelled, issueId: input.issueId, nativeSessionId: randomUUID(), runnerProfileJson });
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
