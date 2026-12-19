import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, environments, heartbeatRuns, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { deferNativeControllerRecovery, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

// A retained-owner wait: the run waits for the source run's lease (resolveNativeControllerRecovery,
// assertNativeRetainedSandboxBinding), so it names no owner run or boot. The executor writes it through
// deferNativeControllerRecovery without `waitingForOwner`, so it records no start either. When its task then refuses
// the resume claim (here: the task is blocked), the re-check re-arms it every 30 s and nothing ends it: a task that
// stays blocked keeps a `running` run, its execution lock and a run slot with no bound.
describe("a retained-owner wait whose task refuses it", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-retained-owner-wait-bound-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  const checkpoint = { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } };

  /** An admitted run that has not reached the provider, holding its task's execution lock. Its admission then meets a
   * retained owner and the executor writes the wait, as native-session-executor.ts does on that outcome. */
  async function retainedOwnerWaiter() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Retained owner wait", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "Next message", responsibleUserId: "test-board",
      status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, issueId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand",
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId, retryAt: new Date(Date.now() + 30_000) });
    return { companyId, agentId, issueId, runId };
  }

  /** The per-run re-check of the live-recovery worker (heartbeat/recovery.ts passes deferIneligible: false). */
  const recheck = (runId: string, now: Date) =>
    claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], deferIneligible: false, now });
  const read = async (runId: string, issueId: string) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { run, coordinator, issue };
  };

  it("is written as a wait that names no owner", async () => {
    const seeded = await retainedOwnerWaiter();
    const { coordinator } = await read(seeded.runId, seeded.issueId);
    expect(coordinator).toMatchObject({ phase: "retryable_failure", failureCode: NATIVE_RETAINED_OWNER_WAIT, leaseOwner: null });
    expect((coordinator.failureDetail as Record<string, unknown>)?.waitingForOwner).toBeUndefined();
  }, 30_000);

  // Within the bound a refused wait is re-checked and left as it is (the Dec 18 ruling).
  it("is re-checked and left running within the bound", async () => {
    const seeded = await retainedOwnerWaiter();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
    const at = new Date(Date.now() + 31_000);
    expect(await recheck(seeded.runId, at)).toEqual([]);
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, phase: coordinator.phase, lock: issue.executionRunId === seeded.runId })
      .toEqual({ runStatus: "running", phase: "retryable_failure", lock: true });
    expect(coordinator.nextAttemptAt!.getTime()).toBeGreaterThan(at.getTime());
  }, 30_000);

  // RED. Past the bound (measured from when the wait began) it is still running and holds the lock: no start is
  // recorded and no owner is named, so the refused-waiter end does not apply to it.
  for (const waited of [{ label: "past the bound", ms: WARM_OWNER_HANDOVER_TIMEOUT_MS + 60_000 }, { label: "28 h", ms: 28 * 3_600_000 }]) {
    it(`does not keep the run and the task's execution lock ${waited.label} after its wait began (task blocked)`, async () => {
      const seeded = await retainedOwnerWaiter();
      await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, seeded.issueId));
      // Re-checked every 30 s while blocked, then once more past the bound.
      expect(await recheck(seeded.runId, new Date(Date.now() + 31_000))).toEqual([]);
      expect(await recheck(seeded.runId, new Date(Date.now() + waited.ms))).toEqual([]);
      const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
      expect({ runStatus: run.status, executionLock: issue.executionRunId === seeded.runId },
        `phase ${coordinator.phase}, ${coordinator.failureCode}`).toEqual({ runStatus: expect.not.stringMatching(/^running$/),
        executionLock: false });
      // The session stays with the task.
      expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
    }, 30_000);
  }
});
