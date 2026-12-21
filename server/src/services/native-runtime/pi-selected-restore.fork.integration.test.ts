import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentTaskSessions, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";

// The store authenticates the destination run and lease; only the database selects a source.
// An expired lease from ordinary reuse is not a live writer and isn't a backup stamp.
describeEmbeddedPostgres("Pi history admission on an empty replacement sandbox", () => {
  const ctx = useEmbeddedPostgres("pi-selected-restore-");
  async function setup() {
    const { db } = ctx;
    const { companyId } = await seedCompanyWithBoardAccess(db, "Restore");
    const agentId = randomUUID(), issueId = randomUUID(), normalizedSessionId = randomUUID(), sessionId = randomUUID();
    const sourceRunId = randomUUID(), runId = randomUUID(), environmentId = randomUUID();
    const oldBox = `bx_${randomUUID()}`, box = `bx_${randomUUID()}`;
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: `Isolated ${environmentId}`, driver: "sandbox" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep the conversation", status: "in_progress", assigneeAgentId: agentId });
    const run = { companyId, agentId, issueId, nativeIssueId: issueId, nativeSessionId: normalizedSessionId,
      invocationSource: "on_demand", runtimeMode: "native", driverKind: "pi_rpc", runnerInstanceId: randomUUID() };
    const profile = (id: string) => ({ sessionCheckpoint: { identity: { companyId, agentId, issueId, runId: id, sessionId: normalizedSessionId },
      sessionId, providerSessionId: sessionId, activeTurnId: null, pendingRuntimeRequests: [] },
      nativeExecutionInput: { binding: { companyId, agentId, issueId, runId: id }, session: { normalizedSessionId }, provider: { kind: "pi_rpc" } } });
    const intent = { v: 1, sourceRunId, runId, normalizedSessionId, sessionId };
    const now = Date.now(), finishedAt = new Date(now - 20_000), admitted = new Date(now - 24_000);
    await db.insert(heartbeatRuns).values([
      { ...run, id: sourceRunId, status: "failed", errorCode: "exit_code_1", sessionIdAfter: sessionId,
        runnerProfileJson: profile(sourceRunId), createdAt: new Date(now - 30_000), startedAt: new Date(now - 27_000), finishedAt },
      { ...run, id: runId, status: "running", sessionIdBefore: sessionId, startedAt: new Date(now - 2_000),
        runnerProfileJson: { ...profile(runId), piHistoryRestore: intent } },
    ]);
    await db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId: normalizedSessionId }, sessionDisplayId: sessionId, lastRunId: sourceRunId });
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId: sourceRunId, agentId, seq: 1, eventType: "turn.started", createdAt: admitted },
      { companyId, runId: sourceRunId, agentId, seq: 2, eventType: "turn.failed", createdAt: finishedAt },
    ]);
    const lease = { companyId, environmentId, issueId, provider: "boat", leasePolicy: "reuse_by_environment" };
    await db.insert(environmentLeases).values([
      { ...lease, providerLeaseId: oldBox, heartbeatRunId: sourceRunId, status: "expired", failureReason: null,
        acquiredAt: new Date(now - 26_000), releasedAt: new Date(now - 18_000), cleanupStatus: "success" },
      { ...lease, providerLeaseId: box, heartbeatRunId: runId, status: "active" },
    ]);
    await db.execute(sql`insert into pi_history_restore_allowlist(company_id, environment_id, agent_id, note)
      values (${companyId}, ${environmentId}, ${agentId}, 'test')`);
    const read = async (destination = box) => {
      const [installed] = await db.execute(sql`select to_regprocedure('public.pi_history_selected_restore_binding(uuid,uuid,text)') is not null as present`);
      const fn = installed!.present ? sql`public.pi_history_selected_restore_binding` : sql`public.pi_history_restore_binding`;
      const rows = await db.execute(sql`select agent_id, predecessor_run_id, session_id, extract(epoch from last_admission_at)*1000 as admitted
        from ${fn}(${companyId}, ${runId}, ${destination}) where predecessor_run_id is not null`);
      return rows.map(row => ({ agent: row.agent_id, source: row.predecessor_run_id, sessionId: row.session_id, admitted: Number(row.admitted) }));
    };
    return { ...run, sourceRunId, runId, oldBox, read, profile, intent, lease,
      expected: [{ agent: agentId, source: sourceRunId, sessionId, admitted: admitted.getTime() }] };
  }

  it("binds the selected session of a terminal run after the original allocation was released, without reviving it", async () => {
    const f = await setup();
    expect(await f.read()).toEqual(f.expected);
    expect(await f.read(f.oldBox)).toEqual([]);
    const [source] = await ctx.db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, f.companyId),
      eq(environmentLeases.heartbeatRunId, f.sourceRunId)));
    expect(source).toMatchObject({ status: "expired", failureReason: null, cleanupStatus: "success" });
  });

  it("does not give an ordinary fresh start or a different agent the failed run's history", async () => {
    const f = await setup();
    const update = (value: Record<string, unknown>) => ctx.db.update(heartbeatRuns).set({ runnerProfileJson: value })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    await update(f.profile(f.runId));
    expect(await f.read()).toEqual([]);
    await update({ ...f.profile(f.runId), piHistoryRestore: f.intent });
    const [other] = await ctx.db.insert(agents).values({ companyId: f.companyId, name: "Another agent", adapterType: "paperclip_runner" }).returning();
    await ctx.db.update(heartbeatRuns).set({ agentId: other!.id }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.sourceRunId)));
    expect(await f.read()).toEqual([]);
  });

  it("refuses while another run holds the source box or after another turn was admitted", async () => {
    const f = await setup();
    const id = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id, companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId,
      nativeSessionId: f.nativeSessionId, runtimeMode: "native", driverKind: "pi_rpc", status: "running", startedAt: new Date(Date.now() - 8_000) });
    await ctx.db.insert(environmentLeases).values({ ...f.lease, heartbeatRunId: id, providerLeaseId: f.oldBox, status: "active" });
    expect(await f.read()).toEqual([]);
    await ctx.db.update(environmentLeases).set({ status: "expired", releasedAt: new Date(), cleanupStatus: "success" })
      .where(and(eq(environmentLeases.companyId, f.companyId), eq(environmentLeases.heartbeatRunId, id)));
    await ctx.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, id)));
    expect(await f.read()).toEqual(f.expected);
    await ctx.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: id, seq: 1, eventType: "turn.accepted" });
    expect(await f.read()).toEqual([]);
  });
});
