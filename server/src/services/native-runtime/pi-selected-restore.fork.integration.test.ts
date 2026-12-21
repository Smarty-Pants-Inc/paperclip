import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { selectPiRestore } from "./pi-selected-restore.fork.js";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentTaskSessions, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";

// Execute the same staging and evidence commands as on a new sandbox, in a private test directory.
const execute: CommandManagedRuntimeRunner["execute"] = request => new Promise((resolve, reject) => {
  const child = spawn(request.command, request.args ?? []);
  let stdout = "", stderr = "";
  child.stdout.on("data", data => { stdout += data; });
  child.stderr.on("data", data => { stderr += data; });
  child.on("error", reject);
  child.on("close", (exitCode, signal) => resolve({ exitCode, signal, stdout, stderr, timedOut: false, pid: child.pid ?? null, startedAt: null }));
  child.stdin.end(request.stdin);
});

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
    return { ...run, sourceRunId, runId, oldBox, box, read, profile, intent, lease,
      expected: [{ agent: agentId, source: sourceRunId, sessionId, admitted: admitted.getTime() }] };
  }

  it.each(["restored", "fresh", "lost pointer", "new generation", "wrong receipt", "wrong run"] as const)(
    "binds a chat replacement before staging and records only a verified re-open: %s", async scenario => {
      const f = await setup(), { db } = ctx;
      const task = and(eq(issues.companyId, f.companyId), eq(issues.id, f.issueId));
      await db.update(issues).set({ conversationAgentId: f.agentId, conversationUserId: "owner", conversationState: "active", conversationSessionGeneration: 2 }).where(task);
      const profile = f.profile(f.runId);
      await db.update(heartbeatRuns).set({ runnerProfileJson: { ...profile, piResumeSourceRunId: f.sourceRunId },
        contextSnapshot: { conversationMode: true, conversationSessionGeneration: 2 } })
        .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
      const previous = { ...profile.sessionCheckpoint, backendKind: "runner" as const, driverKind: "pi_rpc", cursor: "0" };
      const stateDirectory = await mkdtemp(join(tmpdir(), "new-pi-runner-"));
      const box = { stateDirectory, runner: { execute }, providerLeaseId: f.box };
      const events = () => db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, f.companyId),
        eq(heartbeatRunEvents.runId, f.runId), eq(heartbeatRunEvents.eventType, "native.pi_history_restored")));
      try {
        expect(await f.read()).toEqual([]);
        expect(await selectPiRestore(db, box, { ...previous, activeTurnId: "still-running" })).toBeNull();
        const pick = await selectPiRestore(db, box, previous);
        expect(pick).not.toBeNull();
        expect(await f.read()).toEqual(f.expected);
        await pick!.stage();
        const request = join(stateDirectory, `pi-restore-${f.runId}.json`);
        expect(JSON.parse(await readFile(request, "utf8"))).toEqual(f.intent);
        expect((await stat(request)).mode & 0o777).toBe(0o600);
        expect(await events()).toEqual([]);
        if (scenario === "fresh") {
          const fresh = randomUUID();
          expect(await pick!.confirm({ ...previous, providerSessionId: fresh, sessionId: fresh })).toBe(false);
          expect(await f.read()).toEqual([]);
        } else {
          const directory = join(stateDirectory, "pi-sessions", createHash("sha256").update(f.nativeSessionId).digest("hex"));
          await mkdir(directory, { recursive: true });
          const stamp = { v: 1, runId: scenario === "wrong receipt" ? randomUUID() : f.sourceRunId,
            part: 7, end: 1024, throughSha256: "ab".repeat(32), sessionId: previous.sessionId, receiptVersionId: "v7", leafId: "aaaabbbb" };
          await writeFile(join(directory, "pi-history-settle.json"), JSON.stringify(stamp));
          if (scenario === "lost pointer") await db.update(agentTaskSessions).set({ sessionDisplayId: randomUUID() }).where(and(
            eq(agentTaskSessions.companyId, f.companyId), eq(agentTaskSessions.agentId, f.agentId), eq(agentTaskSessions.taskKey, f.issueId)));
          if (scenario === "new generation") await db.update(issues).set({ conversationSessionGeneration: 3 }).where(task);
          if (scenario === "restored") {
            expect(await pick!.confirm(previous)).toBe(true);
            expect(await f.read()).toEqual([]);
            await expect(pick!.confirm(previous)).rejects.toThrow("pi_restore_authority_changed");
            expect(await selectPiRestore(db, box, previous)).toBeNull();
            expect(await events()).toMatchObject([{ payload: { sourceRunId: f.sourceRunId, part: 7, end: 1024, throughSha256: stamp.throughSha256 } }]);
            return;
          }
          const opened = scenario === "wrong run" ? { ...previous, identity: { ...previous.identity, runId: randomUUID() } } : previous;
          await expect(pick!.confirm(opened)).rejects.toThrow(scenario === "wrong receipt" ? "pi_restore_stamp_unverified" :
            scenario === "wrong run" ? "pi_restore_open_mismatch" : "pi_restore_authority_changed");
        }
        expect(await events()).toEqual([]);
      } finally { await rm(stateDirectory, { recursive: true, force: true }); }
    },
  );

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

  it.each(["retained", "pending_cleanup", "missing", "late acquisition", "both released"])(
    "does not borrow a released allocation from before the admitted turn: %s", async status => {
    const f = await setup();
    const at = f.expected[0]!.admitted;
    const source = and(eq(environmentLeases.companyId, f.companyId), eq(environmentLeases.heartbeatRunId, f.sourceRunId));
    // One run, not two runs: the earlier allocation was retired before the actual writer started.
    await ctx.db.update(environmentLeases).set(status === "late acquisition" ? { acquiredAt: new Date(at + 100) }
      : { releasedAt: new Date(at - 1000) }).where(source);
    if (status !== "missing" && status !== "late acquisition") {
      await ctx.db.insert(environmentLeases).values({ ...f.lease, heartbeatRunId: f.sourceRunId, providerLeaseId: `bx_${randomUUID()}`,
        acquiredAt: new Date(at - 500), ...(status === "both released"
          ? { status: "expired", releasedAt: new Date(), cleanupStatus: "success" } : { status }) });
    }
    expect.soft(await f.read()).toEqual([]);
    const profile = f.profile(f.runId);
    await ctx.db.update(heartbeatRuns).set({ runnerProfileJson: { ...profile, piResumeSourceRunId: f.sourceRunId } })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    // No binding must not silently become a fresh start on a restore-enabled destination.
    await expect(selectPiRestore(ctx.db, { stateDirectory: tmpdir(), runner: { execute }, providerLeaseId: f.box },
      { ...profile.sessionCheckpoint, backendKind: "runner", driverKind: "pi_rpc" })).rejects.toMatchObject({ code: "native_checkpoint_resume_refused" });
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
