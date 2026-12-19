import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, controllerInstances, createDb, environments, heartbeatRuns, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

// A run waiting on a warm owner (native_controller_recovery_waiting_for_owner) whose controller boot is gone: the boot
// that held the waiter's own row shut down gracefully (its recovery state is awaiting_runner_reattach) and the boot
// the wait names is gone too. The wait is far past its bound (600 s).
describe("a waiter whose owner's boot is gone, past the bound", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-gone-owner-waiter-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  const checkpoint = { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } };
  const hours = (n: number) => n * 3_600_000;

  async function goneBoot(stoppedHoursAgo: number) {
    const bootId = randomUUID();
    const at = new Date(Date.now() - hours(stoppedHoursAgo));
    await db.insert(controllerInstances).values({ bootId, processSpace: `space-${bootId}`, pid: 4242, startedAt: at,
      renewedAt: at, leaseExpiresAt: at, stoppedAt: at });
    return bootId;
  }

  async function waiter(input: { status: string; namesOwner?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID();
    const rowBoot = await goneBoot(28), ownerBoot = await goneBoot(28);
    await db.insert(companies).values({ id: companyId, name: "Gone owner waiter", issuePrefix: randomUUID().slice(0, 8) });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active", membershipRole: "owner" });
    const [environment] = await db.insert(environments).values({ name: `Sandbox ${runId}`, driver: "sandbox", config: { provider: "daytona" } }).returning();
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home.home }, defaultEnvironmentId: environment.id });
    await db.insert(issues).values({ id: issueId, companyId, title: "Next message", responsibleUserId: "test-board",
      status: input.status, assigneeAgentId: agentId });
    const startedAt = new Date(Date.now() - hours(28));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, issueId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand",
      startedAt, createdAt: startedAt,
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" }, sessionCheckpoint: checkpoint } });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: startedAt }).where(eq(issues.id, issueId));
    const since = startedAt.toISOString();
    const shutdownAt = new Date(startedAt.getTime() + 60_000);
    // As the executor's owner wait writes it, then the graceful shutdown of the row's own boot (heartbeat/recovery.ts
    // suspendNativeRunForShutdown): recovery state awaiting_runner_reattach and the lease time set to the shutdown.
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      nextAttemptAt: new Date(startedAt.getTime() + WARM_OWNER_HANDOVER_TIMEOUT_MS), failureCode: NATIVE_RETAINED_OWNER_WAIT,
      recoveryState: "awaiting_runner_reattach", leaseOwner: null, leaseExpiresAt: shutdownAt, controllerBootId: rowBoot,
      recoveryHistory: [{ at: shutdownAt.toISOString(), restartKind: "graceful", disposition: "restart_suspended", reason: "SIGTERM",
        processPid: null, processStartedAt: null }],
      failureDetail: { originalFailureCode: NATIVE_RETAINED_OWNER_WAIT, recoveryMode: "same_session_resume",
        message: "Waiting for the retained native controller owner to release its lease.",
        providerSessionEstablished: false, providerEventsExist: false,
        ...(input.namesOwner === false ? {} : { waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBoot, since } }) } });
    return { companyId, agentId, issueId, runId };
  }

  /** The per-run re-check of the live-recovery worker (heartbeat/recovery.ts passes deferIneligible: false). */
  const recheck = (runId: string, now = new Date()) =>
    claimNativeSessionResumptions({ db, runnerInstanceId: "worker", runIds: [runId], deferIneligible: false, now });
  const read = async (runId: string, issueId: string) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { run, coordinator, issue };
  };

  // RED. The wait's own bound (WARM_OWNER_HANDOVER_TIMEOUT_MS, 10 min) ends a waiter only when a controller claims it:
  // the claim's admission refuses first (task not todo/in_progress/in_review), and the refusal only re-arms the re-check
  // (+30 s). So a waiter on a task that refuses it stays running and holds the task's execution lock for as long as the
  // task refuses, whatever its bound and although both boots are gone.
  for (const status of ["blocked", "done"]) {
    it(`does not keep the run and the task's execution lock 28 h past the bound (task ${status})`, async () => {
      const seeded = await waiter({ status, namesOwner: true });
      await recheck(seeded.runId);
      // A later re-check at its re-armed time decides the same way.
      await recheck(seeded.runId, new Date(Date.now() + 31_000));
      const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
      expect({ runStatus: run.status, executionLock: issue.executionRunId === seeded.runId },
        `phase ${coordinator.phase}, ${coordinator.failureCode}`).toEqual({ runStatus: expect.not.stringMatching(/^running$/),
        executionLock: false });
      // The session stays with the task.
      expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
    }, 30_000);
  }

  // RED. A wait that names no warm owner (the retained-owner wait: the source run's lease) is not re-armed when the task
  // refuses it: the per-run re-check writes nothing, so nothing looks at it again.
  it("is looked at again (or ended) after a refusal when its wait names no warm owner", async () => {
    const seeded = await waiter({ status: "blocked", namesOwner: false });
    await recheck(seeded.runId);
    const { run, coordinator } = await read(seeded.runId, seeded.issueId);
    const dueAgain = (coordinator.nextAttemptAt?.getTime() ?? 0) > Date.now();
    expect({ dueAgainOrEnded: dueAgain || run.status !== "running" },
      `next attempt ${coordinator.nextAttemptAt?.toISOString()}, run ${run.status}`).toEqual({ dueAgainOrEnded: true });
  }, 30_000);

  // What must still work.
  it("is adopted by a live controller's re-check once its task admits it, keeping the session", async () => {
    const seeded = await waiter({ status: "in_progress", namesOwner: true });
    const claims = await recheck(seeded.runId);
    expect(claims.map(claim => claim.runId)).toEqual([seeded.runId]);
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, phase: coordinator.phase, lock: issue.executionRunId === seeded.runId })
      .toEqual({ runStatus: "running", phase: "observed", lock: true });
    expect(run.runnerProfileJson?.sessionCheckpoint).toEqual(checkpoint);
  }, 30_000);

  it("ends on a person's Stop and frees the task's execution lock", async () => {
    const { heartbeatService } = await import("../heartbeat.js");
    const seeded = await waiter({ status: "blocked", namesOwner: true });
    await heartbeatService(db).cancelRun(seeded.runId, "Stopped from the board", {
      resultJson: { cancelledByActorType: "user", cancelledByUserId: "test-board" } });
    const { run, coordinator, issue } = await read(seeded.runId, seeded.issueId);
    expect({ runStatus: run.status, phase: coordinator.phase, lock: issue.executionRunId === seeded.runId })
      .toEqual({ runStatus: "cancelled", phase: "terminal_failure", lock: false });
    expect(await recheck(seeded.runId, new Date(Date.now() + 31_000))).toEqual([]);
  }, 60_000);
});
