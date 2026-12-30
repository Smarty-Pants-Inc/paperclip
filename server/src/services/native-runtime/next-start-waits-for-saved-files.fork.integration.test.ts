// Fork: an agent's program is too slow to open a saved conversation, and the start falls. The next start waits up to 28 minutes for the
// files: an earlier one gets another sandbox. Real queue, PostgreSQL, executor, Runner and file recovery; provider, model and clock are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, it } from "vitest";
import { agents, agentWakeupRequests, completionContracts, createDb, heartbeatRuns, issueRecoveryActions, issues, nativeHarnessBackups, nativeRunFinalizations,
  nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { expediteFreshContinuationChecks } from "../fresh-continuation-fallback.js";
import { createSystemRecovery, failSystemRecovery, readSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure, type SystemRecoveryState } from "../system-recovery-state.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.", MORE = "And May, please.", MINUTE = 60_000, RETRY = randomUUID();
type Step = (now: SystemRecoveryState, at: number) => SystemRecoveryState | null;
const runs: Step = (now, at) => reserveSystemRecoveryAttempt(now, at + MINUTE);
/** A try fails, and the next one comes five minutes later, unless the reason is final. */
const fails = (...reason: ConstructorParameters<typeof SystemRecoveryFailure>): Step => (now, at) =>
  failSystemRecovery(now, new SystemRecoveryFailure(...reason), { now: at, retryAfterAt: at + 5 * MINUTE });
const again = fails("provider_unavailable", "retry_transient"), givenUp = fails("source_binding_invalid", "service_required");
/** The next try has a time, and never comes. */
const never: Step = (now, at) => ({ ...again(runs(now, at)!, at)!, nextAttemptAt: at + 60 * MINUTE });
const done: Step = now => ({ ...now, state: "complete", phase: "reconcile_effects", nextAttemptAt: null });
const refusedByGit: Step = (now, at) => ({ ...failSystemRecovery(runs(now, at)!, new SystemRecoveryFailure("export_interrupted", "user_action_required"),
  { now: at, cause: { label: "git_operation_in_progress", code: null, status: null } }), intentId: RETRY });

describeEmbeddedPostgres("the next start after a fallen one waits for the files", () => {
  let db: ReturnType<typeof createDb>, t: Awaited<ReturnType<typeof refusingSandboxTask>> | undefined;
  afterEach(async () => { await t?.close(); t = undefined; await db.delete(issueRecoveryActions); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  beforeEach(() => { db = createDb(fixture.current.temporary.connectionString); });
  const holds = (issueId: string) => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
  const started = async (issueId: string) => (await holds(issueId)).some(hold => hold.evidence.freshContinuation);

  // The server looks while the last try is still at work: the files are saved, and it waits for the sandbox to stop.
  (boxSupported ? realProcessIt : realProcessIt.skip).each([["at minute 12", 12, null], ["at minute 25", 25, null],
    ["at minute 25, and a person writes at 14", 25, 14], ["never", 40, null]] as const)("in the same sandbox, files home %s", async (_when, home, writes) => {
    const task = t = await refusingSandboxTask(fixture), { issueId } = task, [first] = await task.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    task.provider.reopenRecordedFolder = true;
    await closeWarmNativeSessionsForEnvironment({ db: task.db, environmentId: task.environmentId, reason: "idle expiry" });
    const saved = and(eq(nativeHarnessBackups.issueId, issueId), eq(nativeHarnessBackups.status, "current"));
    await expect.poll(() => db.$count(nativeHarnessBackups, saved), { timeout: 15_000 }).toBeGreaterThan(0);
    const files = async () => (await holds(issueId)).map(hold => readSystemRecovery(hold.evidence)).find(recovery => recovery !== null);
    const manager = task.pluginWorkerManager, call = manager.call.bind(manager) as (...args: unknown[]) => Promise<unknown>;
    let early: number | null = null, looked = false, fell = 0;
    manager.call = (async (...args: unknown[]) => {
      if (args[1] !== "environmentStopLease" || looked || !(await files())?.preservationOperationIds.length) return call(...args);
      looked = true;
      fell = (await task.runs()).at(-1)!.finishedAt!.getTime();
      for (let minute = 0; minute < home && early === null; minute++) {
        if (minute === writes) await task.say(MORE);
        await settleUnrecoverableExecutions(task.db, new Date(fell + minute * MINUTE));
        if (await started(issueId)) early = minute;
      }
      return call(...args);
    }) as never;
    await task.holdNextResume().then(() => task.say(WORDS));
    expect((await task.drain()).at(-1)!.error).toContain("thread/resume response timed out");
    await task.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); // The server's own periodic pass begins to bring the files home.
    await expect.poll(async () => looked && (early !== null || (await files())?.state === "complete"), { timeout: 60_000 }).toBe(true);
    expect.soft(early, "minute of a start before the files were home").toBe(home > 28 ? 28 : null);
    // Two minutes later the board would have been asked.
    if (home > 28) return expect((await holds(issueId)).map(hold => hold.ownerType)).not.toContain("board");
    for (let n = 0; n < 4 && (await task.runs()).at(-1)!.status !== "succeeded"; n++) {
      await settleUnrecoverableExecutions(task.db, new Date(fell + (home + n) * MINUTE));
      await deliverReconciledExecutions(task.db, task.heartbeat.wakeup);
      await task.heartbeat.resumeDeferredExecutionReceipts({ companyId: task.companyId });
      await task.drain();
    }
    const last = (await task.runs()).at(-1)!;
    expect.soft([last.status, task.boxes.size, await task.heard(WORDS), await task.heard(MORE)], last.error ?? "sandboxes, and how often each message was heard")
      .toEqual(["succeeded", 1, 1, writes === null ? 0 : 1]);
    // Beside a message that waits, the start after a crash of the program begins a new conversation, as before.
    if (writes === null) expect(last.nativeSessionId).toBe(first!.nativeSessionId);
  }, 300_000);

  // What happens to the files at which minute, and the minute of the next start.
  it.each<[string, Record<number, Step>, number, { other?: Step; refused?: number; looks?: number; servers?: true; chat?: true; turn?: "begun" | "ended" }?]>([
    ["home at 25, three tries", { 0: runs, 3: again, 8: runs, 13: again, 18: runs, 25: done }, 25],
    ["home at 18, the server looks between two tries", { 0: runs, 8: again, 13: runs, 18: done }, 18],
    ["home at 18, waiting for a proof that has a time", { 0: runs, 8: fails("agent_stop_unconfirmed", "recheck_evidence"), 13: runs, 18: done }, 18],
    ["one hold given up, the other between two tries", { 0: runs, 8: again, 13: runs, 18: done }, 18, { other: (now, at) => givenUp(runs(now, at)!, at) }],
    ["never home, two servers and a restart", { 0: runs }, 28, { servers: true }],
    ["never home, a next try later than that, looks at 22 and 26", { 0: never }, 28],
    ["never home, a next try later than that, the first look at 5", { 0: never }, 28, { looks: 5 }],
    ["home at 18, a person's Retry refused at 3", { 0: runs, 18: done }, 18, { refused: 3 }],
    ["never home, a person's Retry refused at 14", { 0: runs }, 28, { refused: 14 }],
    ["never home, the turn itself had ended well", { 0: runs }, 28, { turn: "ended" }],
    ["as before: given up at 6", { 0: runs, 6: givenUp }, 10],
    ["as before: a proof without a time", { 0: (now, at) => ({ ...runs(now, at)!, state: "awaiting_evidence" }) }, 10],
    ["as before: no try has begun", { 0: now => now }, 10],
    ["as before: nobody brings files", { 0: () => null }, 10],
    ["as before: nobody brings files, a turn had begun", { 0: () => null }, 10, { turn: "begun" }],
    ["as before: nobody brings files, a chat", { 0: () => null }, 10, { chat: true }],
    ["as before: the save a person's Retry asked for was refused by Git", { 0: refusedByGit }, 0],
  ])("%s", async (_name, steps, expected, more = {}) => {
    const { companyId } = fixture.current, agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), fell = Date.now();
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId,
      ...(more.chat ? { conversationAgentId: agentId, conversationUserId: "owner", conversationState: "active" as const } : {}) });
    const run = { companyId, agentId, issueId }, git = steps[0] === refusedByGit, result = more.turn === "ended" ? runId : null;
    if (result) await db.insert(completionContracts).values({ id: result, companyId, issueId, revision: 1, schemaVersion: "test", policyVersion: "test", risk: "standard",
      completionAuthority: "test", incompleteCriteriaPolicy: "test", contractJson: {}, canonicalSha256: result, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ ...run, id: runId, nativeIssueId: issueId, runtimeMode: "native", nativePhase: "terminal_failure", status: "failed",
      errorCode: "native_session_interrupted", createdAt: new Date(fell - 2 * MINUTE), startedAt: new Date(fell - MINUTE), finishedAt: new Date(fell), completionContractId: result,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" }, resultJson: more.turn ? { firstTurnDispatchCommitted: true } : {} });
    if (result) await db.insert(nativeRunResults).values({ id: result, companyId, issueId, runId, completionContractId: result, schemaStatus: "accepted",
      serverFingerprint: result, canonicalSha256: result, resultJson: { terminal: { runTerminalState: "succeeded" } } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", failureCode: "native_session_interrupted", resultId: result });
    if (git) await db.insert(agentWakeupRequests).values({ id: RETRY, companyId, agentId, source: "on_demand", reason: "task_retry", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: "owner", payload: { issueId, taskRetry: { sourceRunId: runId } } });
    const hold = async (systemRecovery: SystemRecoveryState | null) => (await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", status: "resolved", outcome: "blocked", ownerType: "system", fingerprint: randomUUID(), nextAction: "Recovering saved work",
      cause: git ? "native_workspace_sync_out_retry_exhausted" : "native_continuation_requires_reconciliation",
      evidence: { runId, workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked" }, ...(systemRecovery ? { systemRecovery } : {}) } }).returning())[0]!.id;
    if (more.other) await hold(more.other(createSystemRecovery(runId), fell));
    let now = steps[0]!(createSystemRecovery(runId), fell), start: number | null = null;
    const files = await hold(now), second = createDb(fixture.current.temporary.connectionString);
    for (let minute = more.looks ?? 0; minute <= 40 && start === null; minute++) {
      const at = fell + minute * MINUTE;
      if (minute && now && steps[minute]) {
        now = steps[minute]!(now, at);
        await db.update(issueRecoveryActions).set({ updatedAt: new Date(), evidence: sql`${issueRecoveryActions.evidence}
          || ${JSON.stringify({ systemRecovery: now })}::jsonb` }).where(eq(issueRecoveryActions.id, files));
        if (now?.state === "complete") await db.transaction(tx => expediteFreshContinuationChecks(tx as never, { companyId, issueId, runId }));
      }
      if (minute === more.refused) await db.insert(heartbeatRuns).values({ ...run, status: "cancelled", errorCode: "execution_reconciliation_required",
        createdAt: new Date(at), finishedAt: new Date(at), contextSnapshot: { issueId, wakeReason: "task_retry" } });
      await Promise.all((more.servers ? minute > 15 ? [second] : [db, second] : [db]).map(server => settleUnrecoverableExecutions(server as never, new Date(at))));
      if (await started(issueId)) start = minute;
    }
    expect(start, "minute of the next start").toBe(expected);
  }, 60_000);
});
