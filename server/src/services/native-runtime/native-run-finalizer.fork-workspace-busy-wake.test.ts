// A native run that holds a shared project workspace ends without the generic
// terminal write. A workspace-busy retry parked behind it must become due when
// the holder ends, not when its fallback re-check comes due.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issues, nativeRunFinalizations,
  nativeRunResults, projectWorkspaces, projects, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { parkWorkspaceBusyRetryInTx } from "../../modules/run-dispatch/adapters/workspace-busy-wait.js";
import { WORKSPACE_BUSY_PARKED_RECHECK_MS, WORKSPACE_BUSY_RETRY_REASON } from "../../modules/run-dispatch/domain/wake-context.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED } from "../execution-control-deadline.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../heartbeat/run-lifecycle.js";
import { projectCommittedRun } from "./native-run-projection.js";
import { wakeWorkspaceWaitersAfterCommit } from "../workspace-busy-wake-after-run-end.js";
import { createPostgresWatchdogAdapter } from "../../modules/active-run-watchdog/adapters/postgres.js";
import type { RunProcessCleanupOutcome } from "../../modules/active-run-watchdog/application/types.js";

// Deferred-work promotion runs as usual unless a test makes it fail: then a
// held wake is reported under the run lock and its promotion after commit throws.
const promotion = vi.hoisted(() => ({ fail: false }));
vi.mock("../work-intent-outbox.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../work-intent-outbox.js")>();
  return {
    ...actual,
    promoteDeferredWorkIntents: (...args: Parameters<typeof actual.promoteDeferredWorkIntents>) =>
      promotion.fail ? Promise.resolve(true) : actual.promoteDeferredWorkIntents(...args),
    promoteDeferredWorkIntentsAfterCommit: (...args: Parameters<typeof actual.promoteDeferredWorkIntentsAfterCommit>) =>
      promotion.fail ? Promise.reject(new Error("deferred promotion failed")) : actual.promoteDeferredWorkIntentsAfterCommit(...args),
  };
});

// A private cluster: test 3 gives its own connections a slow deadlock_timeout.
const support = await getEmbeddedPostgresTestSupport({ localOnly: true });
describe.skipIf(!support.supported)("a native holder of a shared project workspace ends", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-workspace-busy-wake-", { localOnly: true });
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function fixture(options: { finalization?: boolean; phase?: "observed" | "committed"; legacy?: boolean } = {}) {
    const companyId = randomUUID(), holderAgentId = randomUUID(), waiterAgentId = randomUUID();
    const projectId = randomUUID(), projectWorkspaceId = randomUUID();
    const holderIssueId = randomUUID(), waiterIssueId = randomUUID(), holderRunId = randomUUID(), waiterRunId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Shared workspace", issuePrefix: `W${companyId.slice(0, 7)}` });
    await db.insert(agents).values([
      { id: holderAgentId, companyId, name: "Holder", adapterType: "paperclip_runner", status: "active" },
      { id: waiterAgentId, companyId, name: "Waiter", adapterType: "paperclip_runner", status: "active" },
    ]);
    await db.insert(projects).values({ id: projectId, companyId, name: "Project", status: "in_progress" });
    await db.insert(projectWorkspaces).values({ id: projectWorkspaceId, companyId, projectId, name: "Shared", isPrimary: true });
    await db.insert(issues).values([
      { id: holderIssueId, companyId, projectId, projectWorkspaceId, title: "Holder task", status: "in_progress", assigneeAgentId: holderAgentId },
      { id: waiterIssueId, companyId, projectId, projectWorkspaceId, title: "Waiter task", status: "todo", assigneeAgentId: waiterAgentId },
    ]);

    // The holder: a native run (or, with `legacy`, a process run) that is still
    // running on the shared workspace.
    await db.insert(heartbeatRuns).values({ id: holderRunId, companyId, agentId: holderAgentId,
      ...(options.legacy ? { runtimeMode: "legacy" } : { nativeIssueId: holderIssueId, runtimeMode: "native" }),
      status: "running", startedAt: new Date(), contextSnapshot: { issueId: holderIssueId } });
    await db.update(issues).set({ executionRunId: holderRunId, checkoutRunId: holderRunId }).where(eq(issues.id, holderIssueId));
    if (options.legacy) return waiter();
    await new PaperclipRunnerToolAuthority(db, { companyId, agentId: holderAgentId, issueId: holderIssueId, runId: holderRunId })
      .execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: "holder-monitor",
        monitor: { nextCheckAt: new Date(Date.now() + 3_600_000).toISOString(), notes: "Check later." } } });
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId: holderIssueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ completionContractId: contractId }).where(eq(heartbeatRuns.id, holderRunId));
    const result = { result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded",
      summary: "Wait for the check.", completionClaim: { contractRevision: "test", objectiveSatisfied: false,
        criteria: [], remainingWork: [{ description: "Check again", blocksCompletion: true }] },
      continuation: { kind: "monitor", summary: "Wait for the check", idempotencyKey: "provider-selected" },
      evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" } };
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId: holderIssueId, runId: holderRunId,
      completionContractId: contractId, serverFingerprint: randomUUID(), canonicalSha256: randomUUID(),
      schemaStatus: "accepted", resultJson: result });
    if (options.finalization !== false)
      await db.insert(nativeRunFinalizations).values({ companyId, issueId: holderIssueId, runId: holderRunId, phase: options.phase ?? "observed", resultId });
    return waiter(resultId);

    // The waiter: a workspace-busy retry behind the holder whose retry time has come.
    async function waiter(resultId = "") {
      await db.insert(heartbeatRuns).values({ id: waiterRunId, companyId, agentId: waiterAgentId, status: "scheduled_retry",
        scheduledRetryReason: WORKSPACE_BUSY_RETRY_REASON, scheduledRetryAt: new Date(Date.now() - 1_000),
        contextSnapshot: { issueId: waiterIssueId, workspaceBusyWait: { key: `project:${projectWorkspaceId}`, holderRunId,
          waitingSince: new Date(Date.now() - 60_000).toISOString(), issueExecutionWorkspaceId: null, issueProjectWorkspaceId: projectWorkspaceId } } });

      const readRun = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
      const park = async () => db.transaction(async tx => parkWorkspaceBusyRetryInTx(tx as unknown as Db, await readRun(waiterRunId), new Date()));
      return { companyId, holderRunId, holderIssueId, resultId, waiterRunId, readRun, park };
    }
  }

  it("makes the parked waiter due when the native finalizer ends the holder", async () => {
    const f = await fixture();
    // An earlier wake made the waiter due while the holder still ran; the
    // promotion check found the holder live and parked it for the fallback.
    expect(await f.park()).toBe(true);
    const parked = await f.readRun(f.waiterRunId);
    expect(parked.status).toBe("scheduled_retry");
    expect(parked.scheduledRetryAt!.getTime()).toBeGreaterThan(Date.now() + WORKSPACE_BUSY_PARKED_RECHECK_MS - 60_000);

    await finalizeNativeRun({ db, runId: f.holderRunId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const holder = await f.readRun(f.holderRunId);
    expect(holder.status).toBe("succeeded");
    expect(holder.finishedAt).not.toBeNull();

    // Due now, not after the fallback re-check.
    const woken = await f.readRun(f.waiterRunId);
    expect(woken.status).toBe("scheduled_retry");
    expect(woken.scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.now());
    // Promotion no longer keeps it parked: the holder has ended.
    expect(await f.park()).toBe(false);
  }, 60_000);

  it("makes the parked waiter due when the control deadline fails the holder outside the native runtime", async () => {
    // No native finalization record: the abandoned control deadline, not the
    // native finalizer, ends this holder (a direct terminal write).
    const f = await fixture({ finalization: false });
    expect(await f.park()).toBe(true);
    await db.update(heartbeatRuns).set({ executionControlDeadlineAt: new Date(Date.now() - 1_000) })
      .where(eq(heartbeatRuns.id, f.holderRunId));

    await reconcileAbandonedExecutionControl(db);
    const holder = await f.readRun(f.holderRunId);
    expect(holder.status).toBe("failed");
    expect(holder.errorCode).toBe(EXECUTION_FINALIZATION_DEADLINE_EXCEEDED);

    const woken = await f.readRun(f.waiterRunId);
    expect(woken.status).toBe("scheduled_retry");
    expect(woken.scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.now());
    expect(await f.park()).toBe(false);
  }, 60_000);

  it("does not deadlock when the generic terminal write and the native finalizer end the same holder at once", async () => {
    const f = await fixture();
    expect(await f.park()).toBe(true);
    // A deadlock would be detected after deadlock_timeout and the victim's
    // transaction retried, which hides it. Make detection slower than this
    // test's patience, so a lock cycle shows as writers that never finish.
    // Only this test's own connections get the setting (a startup parameter
    // of its private cluster's superuser); the server configuration is unchanged.
    const url = new URL(temporary.connectionString);
    url.searchParams.set("deadlock_timeout", "20s");
    // Its own pool, sized for the gate, both writers and their wakes.
    const raceDb = createDb(url.toString(), { maxConnections: 8 });
    let releaseGate: () => void = () => {};
    let gate: Promise<void> | undefined;
    try {
      const [setting] = await raceDb.execute(sql`show deadlock_timeout`) as unknown as Array<{ deadlock_timeout: string }>;
      expect(setting!.deadlock_timeout).toBe("20s");
      // The generic terminal write (writeRunStatus) locks the waiters and then
      // the holder. Hold the waiter row so both writers queue on it, the generic
      // writer first, then release it and let them run.
      const gateOpen = new Promise<void>((resolve) => { releaseGate = resolve; });
      let gateHeld!: () => void;
      const gateLocked = new Promise<void>((resolve) => { gateHeld = resolve; });
      gate = raceDb.transaction(async (tx) => {
        await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.waiterRunId)).for("update");
        gateHeld();
        await gateOpen;
      });
      // A gate transaction that fails before it holds the row fails the test
      // here, rather than leaving it waiting for a lock that never comes.
      const gateEnded = gate.then(() => { throw new Error("the gate ended before it held the waiter row"); });
      gateEnded.catch(() => {});
      await Promise.race([gateLocked, gateEnded]);
      const lockWaiters = async () => Number((await db.execute(sql`select count(*)::int as n from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock'`) as unknown as Array<{ n: number }>)[0]!.n);
      const waitUntil = async (ready: () => Promise<boolean>) => {
        const deadline = Date.now() + 20_000;
        while (!(await ready())) {
          if (Date.now() > deadline) throw new Error("the writers did not reach the waiter lock");
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      };

      const generic = createHeartbeatLifecycle(raceDb, { emitTerminalAgentTaskRun: () => {} } as unknown as HeartbeatLifecycleDependencies)
        .setRunStatus(f.holderRunId, "cancelled", { finishedAt: new Date(), errorCode: "test_generic_cancel", error: "Generic end" });
      const genericSettled = generic.then(() => "ok", (error: unknown) => error);
      await waitUntil(async () => await lockWaiters() >= 1);
      let nativeDone = false;
      const native = finalizeNativeRun({ db: raceDb, runId: f.holderRunId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const nativeSettled = native.then(() => "ok", (error: unknown) => error).finally(() => { nativeDone = true; });
      // The native writer now queues on the waiter row too (or, if it never
      // wakes waiters, has already finished).
      await waitUntil(async () => nativeDone || await lockWaiters() >= 2);
      releaseGate();
      await gate;

      // Both writers finish well before a deadlock could be detected.
      const finished = await Promise.race([
        Promise.all([genericSettled, nativeSettled]),
        new Promise<"lock cycle">((resolve) => setTimeout(() => resolve("lock cycle"), 10_000)),
      ]);
      expect(finished).toEqual(["ok", "ok"]);
      const holder = await f.readRun(f.holderRunId);
      expect(["succeeded", "cancelled"]).toContain(holder.status);
      const woken = await f.readRun(f.waiterRunId);
      expect(woken.status).toBe("scheduled_retry");
      expect(woken.scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.now());
    } finally {
      // Released here too, so a polling timeout cannot leave the row held.
      releaseGate();
      await gate?.catch(() => {});
      await raceDb.$client.end();
    }
  }, 60_000);

  it("still wakes the waiter when the deferred-work promotion after a projection fails", async () => {
    // A committed native result whose run still reads running: the projection
    // repair (projectCommittedRun) ends it, then promotes held deferred work.
    const f = await fixture({ phase: "committed" });
    expect(await f.park()).toBe(true);
    promotion.fail = true;
    try {
      await expect(projectCommittedRun({ db, run: await f.readRun(f.holderRunId),
        coordinator: { resultId: f.resultId, issueId: f.holderIssueId } })).rejects.toThrow("deferred promotion failed");
    } finally {
      promotion.fail = false;
    }
    const holder = await f.readRun(f.holderRunId);
    expect(holder.status).toBe("succeeded");

    // The end committed and the promotion failed; the waiter is still due now.
    const woken = await f.readRun(f.waiterRunId);
    expect(woken.status).toBe("scheduled_retry");
    expect(woken.scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.now());
    expect(await f.park()).toBe(false);
  }, 60_000);

  it("wakes after the outermost commit of a savepoint end, and not after a rollback", async () => {
    const f = await fixture();
    expect(await f.park()).toBe(true);
    const parkedAt = (await f.readRun(f.waiterRunId)).scheduledRetryAt!.getTime();
    // A witness that the scheduled callback has run: its first act is to open
    // the wake transaction on the root handle, synchronously.
    let wakesStarted = 0;
    const witnessDb = new Proxy(db, {
      get: (target, key) => key === "transaction"
        ? (...args: Parameters<Db["transaction"]>) => { wakesStarted++; return target.transaction(...args); }
        : Reflect.get(target, key),
    });
    // The holder ends in a savepoint that is released, then the outer
    // transaction scheduling the wake runs it only after the outermost commit.
    const endInSavepoint = (rollBack: boolean) => db.transaction(async (outer) => {
      await outer.transaction(async (savepoint) => {
        await savepoint.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
          .where(eq(heartbeatRuns.id, f.holderRunId));
        wakeWorkspaceWaitersAfterCommit(witnessDb, f.holderRunId);
      });
      // The savepoint is released; the outer transaction is still open.
      expect(wakesStarted).toBe(0);
      if (rollBack) throw new Error("rolled back");
    });

    await expect(endInSavepoint(true)).rejects.toThrow("rolled back");
    expect(wakesStarted).toBe(0);
    await new Promise((resolve) => setTimeout(resolve, 500));
    expect(wakesStarted).toBe(0);
    expect((await f.readRun(f.holderRunId)).status).toBe("running");
    expect((await f.readRun(f.waiterRunId)).scheduledRetryAt!.getTime()).toBe(parkedAt);

    await endInSavepoint(false);
    expect(wakesStarted).toBe(1);
    expect((await f.readRun(f.holderRunId)).status).toBe("cancelled");
    await vi.waitFor(async () => {
      expect((await f.readRun(f.waiterRunId)).scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.now());
    }, { timeout: 5_000, interval: 50 });
  }, 60_000);

  // The watchdog folds a quiet process run whose task is done. The fold commits
  // first; only then is the run's process asked to stop.
  async function foldQuietProcessRun(cleanup: () => Promise<RunProcessCleanupOutcome>) {
    const f = await fixture({ legacy: true });
    expect(await f.park()).toBe(true);
    const parkedAt = (await f.readRun(f.waiterRunId)).scheduledRetryAt!.getTime();
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.holderIssueId));
    const run = await f.readRun(f.holderRunId);
    const fold = createPostgresWatchdogAdapter(db).foldSourceResolvedRun(f.companyId, {
      run: { id: run.id, companyId: run.companyId, agentId: run.agentId, status: run.status, lastOutputAt: run.lastOutputAt,
        lastOutputSeq: run.lastOutputSeq, lastOutputStream: run.lastOutputStream, processStartedAt: run.processStartedAt,
        startedAt: run.startedAt, createdAt: run.createdAt, sourceIssueId: f.holderIssueId, resultJson: run.resultJson,
        wakeupRequestId: null, processPid: null, processGroupId: null, controllerBootId: null },
      sourceIssue: { id: f.holderIssueId, identifier: null, status: "done", originKind: null, isRecoveryOriginKind: false },
      evidence: { kind: "activity", id: randomUUID(), createdAt: new Date(), action: "issue.updated" },
      existingEvaluation: null, silenceStartedAt: null, silenceAgeMs: null, now: new Date(),
      admission: { controllerBootId: randomUUID(), expectedOwnerBootId: null, quietMs: 0, adapterType: "process", cleanup },
    });
    return { f, parkedAt, fold };
  }

  it("has the watchdog ask the holder's process to stop before it wakes the waiter", async () => {
    let cleanupInvoked!: () => void;
    const invoked = new Promise<void>((resolve) => { cleanupInvoked = resolve; });
    let finishCleanup!: (outcome: RunProcessCleanupOutcome) => void;
    const { f, parkedAt, fold } = await foldQuietProcessRun(() => {
      cleanupInvoked();
      return new Promise((resolve) => { finishCleanup = resolve; });
    });
    const foldEnded = fold.then(() => { throw new Error("the fold ended without asking for cleanup"); });
    foldEnded.catch(() => {});
    await Promise.race([invoked, foldEnded]);

    // The fold has committed and the cleanup is pending: the waiter stays parked.
    expect((await f.readRun(f.holderRunId)).status).toBe("succeeded");
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect((await f.readRun(f.waiterRunId)).scheduledRetryAt!.getTime()).toBe(parkedAt);

    finishCleanup({ attempted: false, outcome: "no_process_metadata", adapterType: "process" });
    expect(await fold).toEqual({ kind: "folded", evaluationIssueId: null });
    expect((await f.readRun(f.waiterRunId)).scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.now());
    expect(await f.park()).toBe(false);
  }, 60_000);

  it("still has the watchdog wake the waiter when the holder's process cleanup fails", async () => {
    const { f, fold } = await foldQuietProcessRun(() => Promise.reject(new Error("cleanup failed")));
    await expect(fold).rejects.toThrow("cleanup failed");
    expect((await f.readRun(f.holderRunId)).status).toBe("succeeded");
    expect((await f.readRun(f.waiterRunId)).scheduledRetryAt!.getTime()).toBeLessThanOrEqual(Date.now());
    expect(await f.park()).toBe(false);
  }, 60_000);
});
