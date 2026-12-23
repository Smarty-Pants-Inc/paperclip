/**
 * A native run whose failure blocks its task leaves a board-owned hold, and the executor sets the task to Blocked with
 * issueService.update, which logs no activity. So a person saw a blocked task with nothing in its history that said why
 * or who unblocks it. A first native_provider_process_crashed is such a failure: it stays the board's, as before, and
 * the block is now saved as an issue.updated row (status, previous status, reason, unblock owner), published once the
 * failure's transaction commits.
 */
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agentTaskSessions, agents, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns,
  issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

const provider = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>()), executeNativeSession: provider.execute,
}));
import { NativeProviderProcessCrashedError, NativeProviderTerminalFailure } from "../../vendor/paperclip-runner/index.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { heartbeatService } from "../heartbeat.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { createReleaseIssueExecution } from "../../modules/wake-queue/application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "../../modules/wake-queue/adapters/postgres.js";

describe("the activity of a native failure that blocks its task", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("native-provider-crash-hold-"); db = createDb(temporary.connectionString); });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** One agent with a task in progress and a native run that fails at provider start. */
  async function failedRun(failure: Error, options: { beforeRun?: (f: { companyId: string; issueId: string }) => Promise<void> | void;
    pi: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), boardUserId = `board-${companyId}`;
    await db.insert(companies).values({ id: companyId, name: "Crash hold", issuePrefix: `C${companyId.slice(0, 6).toUpperCase().replace(/-/g, "")}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner", permissions: {},
      adapterConfig: { provider: "opencode", model: "test-model" } });
    await db.insert(authUsers).values({ id: boardUserId, name: "Board", email: `${boardUserId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: boardUserId, status: "active", membershipRole: "owner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Reconcile the ledger", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: boardUserId, responsibleUserId: boardUserId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, responsibleUserId: boardUserId, contextSnapshot: { issueId } });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [run] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId)).returning();
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: randomUUID() });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
      provider: options.pi ? { kind: "pi_rpc", model: "test/model" } as never : { kind: "codex", model: "test-model" },
      task: { identifier: issueId, title: issue!.title, description: null, prompt: "Continue the task using its history.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: options.pi ? "pi_rpc" : "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
      interactionResponses: [], credentialBindings: [],
    };
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution,
      ...(options.pi ? { sessionCheckpoint: { identity: { runId, sessionId: native.normalizedSessionId } } } : {}) },
      ...(options.pi ? { driverKind: "pi_rpc", nativeSessionId: native.normalizedSessionId } : {}) }).where(eq(heartbeatRuns.id, runId));
    // A Pi run's saved task session, as the run's own write leaves it: it names this run and this session.
    if (options.pi) await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { sessionId: native.normalizedSessionId }, sessionDisplayId: native.normalizedSessionId, lastRunId: runId });
    await options.beforeRun?.({ companyId, issueId });
    provider.execute.mockReset().mockRejectedValue(failure);
    const unexpected = async () => { throw new Error("Unexpected provider call"); };
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend: { descriptor: unexpected, openSession: unexpected } })
      .catch(() => undefined);
    return { companyId, agentId, issueId, runId, boardUserId };
  }
  /** The failed run's release of its task, as the heartbeat runs it after the failure (the wake queue's own release). */
  async function release(f: { companyId: string; runId: string }) {
    const releaseQueue = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(db, { resolveResponsibleUserId: async () => null,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }), resolveSessionBeforeForWakeup: async () => null }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} } as never,
    });
    return releaseQueue({ companyId: f.companyId, runId: f.runId, now: new Date() });
  }
  const crash = () => new NativeProviderProcessCrashedError("the provider process was killed by SIGKILL", null);
  const rows = (issueId: string) => db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.updated")));

  function watch() {
    const seen: Array<{ action: string; entityId: string }> = [];
    let off = () => {};
    return { seen, beforeRun: ({ companyId }: { companyId: string }) => {
      off = subscribeCompanyLiveEvents(companyId, event => {
        if (event.type === "activity.logged") seen.push({ action: (event.payload as { action: string }).action, entityId: (event.payload as { entityId: string }).entityId });
      });
    }, stop: () => off() };
  }

  it.each([{ driver: "Pi", pi: true }, { driver: "non-Pi", pi: false }])(
    "a $driver run's first provider crash stays the board's: blocked, with one activity row, and the system continues nothing",
    async ({ pi }) => {
      const f = await failedRun(crash(), { pi });
      await release(f);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
      expect({
        hold: { kind: hold?.kind, cause: hold?.cause, ownerType: hold?.ownerType, status: hold?.status },
        task: (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status,
        rows: (await rows(f.issueId)).map(row => row.details),
      }).toEqual({
        hold: { kind: "active_run_watchdog", cause: "native_provider_process_crashed", ownerType: "board", status: "active" },
        task: "blocked",
        rows: [{ status: "blocked", previousStatus: "in_progress", reason: "native_provider_process_crashed", unblockOwner: "board" }],
      });
      await settleUnrecoverableExecutions(db, new Date());
      await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
      const next = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId))))
        .filter(run => run.id !== f.runId);
      expect(next, "the system continues nothing the board holds").toEqual([]);
      expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id)))[0])
        .toMatchObject({ ownerType: "board", status: "active" });
    }, 120_000);

  it("publishes the row once, after the commit", async () => {
    const watcher = watch();
    try {
      const f = await failedRun(new NativeProviderTerminalFailure("provider_failed", false), { pi: true, beforeRun: watcher.beforeRun });
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("blocked");
      const saved = await rows(f.issueId);
      expect(saved).toHaveLength(1);
      expect(saved[0]!.details).toMatchObject({ status: "blocked", previousStatus: "in_progress", unblockOwner: "board" });
      expect(watcher.seen.filter(event => event.action === "issue.updated" && event.entityId === f.issueId)).toHaveLength(1);
    } finally { watcher.stop(); }
  }, 120_000);

  it("saves and publishes nothing when the failure's transaction rolls back", async () => {
    const watcher = watch();
    const guard = `refuse_hold_${randomUUID().replaceAll("-", "")}`;
    await db.execute(sql.raw(`create function ${guard}() returns trigger language plpgsql as $$ begin raise exception 'hold write refused'; end $$`));
    try {
      await db.execute(sql.raw(`create trigger ${guard} before insert on issue_recovery_actions for each row execute function ${guard}()`));
      const f = await failedRun(new NativeProviderTerminalFailure("provider_failed", false), { pi: true, beforeRun: watcher.beforeRun });
      expect(await rows(f.issueId)).toEqual([]);
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).not.toBe("blocked");
      expect(watcher.seen.filter(event => event.action === "issue.updated" && event.entityId === f.issueId)).toEqual([]);
    } finally {
      watcher.stop();
      await db.execute(sql.raw(`drop trigger if exists ${guard} on issue_recovery_actions`));
      await db.execute(sql.raw(`drop function if exists ${guard}()`));
    }
  }, 120_000);
});
