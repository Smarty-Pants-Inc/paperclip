import { randomUUID } from "node:crypto";
import { agents, agentWakeupRequests, companies, completionContracts, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { cancelNativeSession } from "../native-runtime/native-session-executor.js";
import { settleOwnableKind } from "./ownership-invariant-report.js";

const support = await getEmbeddedPostgresTestSupport();

// A claimed wake is settled from its run's own outcome once nothing can change that outcome.
describe.skipIf(!support.supported)("claimed wake of a stopped pending native retry", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-claimed-wake-stopped-retry");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
  });

  /** A native run that failed and waits for its automatic retry, with the wake it claimed. */
  async function failedRetry(coordinator: Partial<typeof nativeRunFinalizations.$inferInsert> = {}, options: { result?: boolean } = {}) {
    const [company] = await db.insert(companies).values({ name: "Retry stop", issuePrefix: "RS" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Native agent", adapterType: "paperclip_runner" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Native task", status: "in_progress",
      assigneeAgentId: agent.id }).returning();
    const finishedAt = new Date(Date.now() - 60_000);
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id,
      nativeIssueId: issue.id, contextSnapshot: { issueId: issue.id }, status: "failed", runtimeMode: "native",
      runtimeModeResolvedAt: finishedAt, startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt,
      nativePhase: "retryable_failure", errorCode: "native_provider_failed", error: "The provider failed." }).returning();
    await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, issue.id));
    const contractId = randomUUID();
    if (options.result) await db.insert(completionContracts).values({ id: contractId, companyId: company.id, issueId: issue.id,
      revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    if (options.result) await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, run.id));
    const [result] = options.result ? await db.insert(nativeRunResults).values({ companyId: company.id, issueId: issue.id,
      runId: run.id, completionContractId: contractId, serverFingerprint: "test", schemaStatus: "accepted",
      resultJson: {}, canonicalSha256: "0".repeat(64) }).returning() : [];
    await db.insert(nativeRunFinalizations).values({ runId: run.id, companyId: company.id, issueId: issue.id,
      phase: "retryable_failure", nextAttemptAt: new Date(Date.now() + 60_000), ...coordinator,
      ...(result ? { resultId: result.id } : {}) });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id,
      source: "assignment", reason: "issue_assigned", status: "claimed", runId: run.id, claimedAt: finishedAt,
      payload: { issueId: issue.id } }).returning();
    const read = async () => ({
      wake: (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)))[0]!,
      run: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!,
      coordinator: (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id)))[0]!,
    });
    return { run, wake, read };
  }

  const settle = (runId: string) => settleOwnableKind(db, "wake_request_claimed", { runIds: [runId] });

  it("settles the claimed wake once a person's Stop retires the pending retry", async () => {
    const { run, read } = await failedRetry();
    await cancelNativeSession(run.id, "Stop the pending retry", { db, scope: "run" }).catch(() => undefined);
    const stopped = await read();
    expect(stopped.coordinator).toMatchObject({ phase: "terminal_failure", failureCode: "native_retry_cancelled", resultId: null });
    // The run row carries the coordinator's final phase.
    expect(stopped.run.nativePhase, JSON.stringify(stopped.run)).toBe("terminal_failure");
    await settle(run.id);
    await settle(run.id);
    const after = await read();
    expect(after.wake.status, JSON.stringify(after.wake)).toBe(after.run.status === "succeeded" ? "completed" : after.run.status);
    expect(after.wake.finishedAt?.toISOString()).toBe(after.run.finishedAt?.toISOString());
  }, 60_000);

  it("settles a claim already left behind: the run is finished and its coordinator terminal with nothing to project", async () => {
    // The shape recorded on production: the Stop fenced the coordinator, the run row kept its retryable phase.
    const { run, read } = await failedRetry({ phase: "terminal_failure", failureCode: "native_retry_cancelled",
      recoveryState: "blocked", nextAttemptAt: null });
    await settle(run.id);
    const after = await read();
    expect(after.wake).toMatchObject({ status: "failed", error: "The provider failed." });
    expect(after.wake.finishedAt?.toISOString()).toBe(after.run.finishedAt?.toISOString());
  }, 60_000);

  it("keeps waiting while the coordinator is not terminal", async () => {
    const { run, read } = await failedRetry();
    await settle(run.id);
    expect((await read()).wake.status).toBe("claimed");
  }, 60_000);

  it("keeps waiting while a terminal coordinator still has a result to project", async () => {
    const { run, read } = await failedRetry({ phase: "terminal_failure", failureCode: "native_provider_failed",
      nextAttemptAt: null }, { result: true });
    await settle(run.id);
    expect((await read()).wake.status).toBe("claimed");
  }, 60_000);

  it("keeps waiting while a committed coordinator's projection is pending", async () => {
    const { run, read } = await failedRetry({ phase: "committed", nextAttemptAt: null }, { result: true });
    await settle(run.id);
    expect((await read()).wake.status).toBe("claimed");
  }, 60_000);
});
