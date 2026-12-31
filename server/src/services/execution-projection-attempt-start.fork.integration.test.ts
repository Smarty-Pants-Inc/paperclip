import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, environments, heartbeatRunEvents, heartbeatRuns, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "../__tests__/helpers/isolated-test-home.js";
import { executionProjectionsForRuns } from "./execution-projection.js";
import { heartbeatService } from "./heartbeat.js";
import { claimNativeSessionResumptions } from "./native-runtime/native-finalization-reconciler.js";

// The page tells by the run's receipts which turn is on. It needs to know where the current attempt begins, and each turn's start.
describe("what the page needs to tell which turn is on", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("attempt-start-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  async function running() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Attempt start", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "Next message", responsibleUserId: "test-board", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, issueId,
      scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand", startedAt: new Date(),
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" },
        sessionCheckpoint: { providerSessionId: "kept", providerIdentity: { kind: "codex", id: "kept" } } } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", attempt: 1, leaseOwner: "server",
      leaseExpiresAt: new Date(Date.now() + 600_000) });
    const records = async (...types: string[]) => {
      for (const eventType of types) {
        const [run] = await db.update(heartbeatRuns).set({ nextEventSeq: sql`${heartbeatRuns.nextEventSeq} + 1` }).where(eq(heartbeatRuns.id, runId)).returning();
        await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: run!.nextEventSeq - 1, eventType, stream: "system", level: "info",
          payload: { prpEvent: { eventType } } });
      }
    };
    const starts = async () => (await executionProjectionsForRuns(db, companyId, [runId])).get(runId)?.attemptStart;
    const breaksOff = () => db.update(nativeRunFinalizations).set({ phase: "retryable_failure", failureCode: "native_session_interrupted",
      failureDetail: { originalFailureCode: "native_session_interrupted", recoveryMode: "same_session_resume", recoverable: true,
        providerSessionEstablished: true, checkpointExists: true }, nextAttemptAt: new Date(Date.now() - 1_000), leaseOwner: null, leaseExpiresAt: null })
      .where(eq(nativeRunFinalizations.runId, runId));
    const entry = (claim: Record<string, unknown>) => db.update(nativeRunFinalizations).set({
      recoveryHistory: sql`${nativeRunFinalizations.recoveryHistory} || ${JSON.stringify([claim])}::jsonb` }).where(eq(nativeRunFinalizations.runId, runId));
    return { companyId, agentId, runId, records, starts, breaksOff, entry };
  }

  it("names where the run was taken up again, by the real claim", async () => {
    const f = await running();
    await f.records("native.process_start_requested", "session.started", "turn.started", "item.started");
    expect(await f.starts(), "first attempt").toBeUndefined();
    await f.breaksOff();
    const errors: unknown[] = [];
    const claims = await claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [f.runId], deferIneligible: false, onError: error => errors.push(error) });
    expect({ claimed: claims.map(claim => claim.runId), errors }).toEqual({ claimed: [f.runId], errors: [] });
    expect(await f.starts(), "taken up again").toEqual({ seq: 4, at: expect.any(String) });
  }, 60_000);

  it("heeds only a claim that starts a new Runner", async () => {
    const f = await running();
    await f.entry({ disposition: "reattach_remote_runner", progressWatermarkSeq: 3, at: "2027-01-01T00:00:03.000Z" });
    expect(await f.starts(), "reattached to a living Runner").toBeUndefined();
    await f.entry({ disposition: "reattach_remote_runner", progressWatermarkSeq: 5, retiredRunnerCommandId: "stop-1" });
    expect(await f.starts(), "that Runner was told to stop").toEqual({ seq: 5 });
    await f.entry({ disposition: "resume_dead_runner", progressWatermarkSeq: 7 });
    await f.entry({ disposition: "reattach_existing_runner", progressWatermarkSeq: 9 });
    expect(await f.starts(), "the newest new Runner").toEqual({ seq: 7 });
    await f.entry({ disposition: "same_run_resume", at: "2027-01-01T00:00:09.000Z" });
    expect(await f.starts(), "claimed by the server before this version").toEqual({ at: "2027-01-01T00:00:09.000Z" });
  }, 60_000);

  it("gives a turn's start to the compact read", async () => {
    const f = await running();
    await f.records("turn.submitted", "turn.started", "turn.accepted", "harness.diagnostic");
    const events = await heartbeatService(db).listEvents(f.runId, 0, 200, "conversation");
    expect(events.map(event => [event.seq, event.eventType])).toEqual([[2, "turn.started"]]);
  }, 60_000);
});
