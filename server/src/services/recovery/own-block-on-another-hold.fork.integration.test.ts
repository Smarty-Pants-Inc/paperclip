// Fork: two starts of a task fall. When the second one ends, the server blocks the task for it and notes that on whatever hold is open on
// the task: often the first one's, however old. The continuation looked for the note on its own run's holds only, took the block for
// somebody's decision and left the task on Blocked, the person's message with it. Real PostgreSQL, wake queue and continuation.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { agents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { useRestartRecovery } from "../../__tests__/helpers/restart-recovery.js";
import { createWakeQueue } from "../../modules/wake-queue/index.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { filterZombieCoalesceTarget } from "../heartbeat.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../heartbeat/queue.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../heartbeat/run-state.js";
import { issueService } from "../issues.js";

type Deps = Parameters<typeof createWakeQueue>[1];

describeEmbeddedPostgres("a block of the server's own that is noted on another run's hold", () => {
  const box = useRestartRecovery();
  const task = async (id: string) => (await box.current().db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const holds = (id: string) => box.current().db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, id));
  const go = (runId: string) => ensureFreshContinuation(box.current().db, { companyId: box.current().companyId, runId, trigger: "held_recovery" });

  /** What the server does with the task when a run of it has ended (wake queue). */
  async function release(runId: string) {
    const { db, companyId } = box.current(), prep = createHeartbeatRunPreparation(db), state = createHeartbeatRunState(db);
    const never = async (): Promise<never> => { throw new Error("Unexpected stranded task during release"); };
    await createWakeQueue(db, {
      resolveResponsibleUserId: (input: Parameters<Deps["resolveResponsibleUserId"]>[0]) => prep.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }),
      getRoutineEnv: (input: Parameters<Deps["getRoutineEnv"]>[0]) => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveSessionBeforeForWakeup: async (input: Parameters<Deps["resolveSessionBeforeForWakeup"]>[0]) => state.resolveSessionBeforeForWakeup(
        (await db.select().from(agents).where(eq(agents.id, input.agentId)))[0]!, input.taskKey),
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: never, escalateStrandedRecoveryIssueInPlace: never },
    }).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
  }

  const SERVERS = [["one server", ""], ["servers that share their work", "true"]] as const;
  type Shared = (typeof SERVERS)[number][1];
  const shareWork = (shared: Shared) => vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
  afterEach(() => { shareWork(""); });

  /** The first start fell so long ago, and its hold is open still. Then the second one fell, and the server blocked the task for it. */
  async function twoFalls(minutes: number, shared: Shared) {
    // The turn before all that needs somebody who takes the shared work. It is only the task's past here.
    shareWork("");
    const { db, companyId, agentId, owner } = box.current(), second = await box.interrupted({ actor: owner, owed: true });
    shareWork(shared);
    const ended = new Date((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.runId)))[0]!.createdAt.getTime() - minutes * 60_000 - 1_000);
    const [first] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: second.issueId, nativeIssueId: second.issueId, runtimeMode: "native", status: "failed",
      nativePhase: "terminal_failure", errorCode: "native_session_interrupted", contextSnapshot: { issueId: second.issueId }, createdAt: ended, startedAt: ended, finishedAt: ended }).returning();
    await db.insert(nativeRunFinalizations).values({ runId: first!.id, companyId, issueId: second.issueId, phase: "terminal_failure", failureCode: "native_session_interrupted", recoveryState: "blocked", createdAt: ended, updatedAt: ended });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: second.issueId, kind: "active_run_watchdog", status: "active", ownerType: "system", returnOwnerAgentId: agentId,
      cause: "native_session_interrupted", fingerprint: `first:${first!.id}`, nextAction: "Resume the exact persisted native session on the same heartbeat run.", createdAt: ended, updatedAt: ended,
      evidence: { runId: first!.id, freshContinuationCheck: { kind: "successor_exists", checks: 1, reason: null, checkedAt: ended.getTime(), nextCheckAt: null } } });
    await release(second.runId);
    const blocked = await task(second.issueId);
    expect(blocked.status).toBe("blocked");
    // The state that this is about: the note stands on the first one's hold, and on no other.
    expect((await holds(second.issueId)).filter(hold => hold.evidence.nativeFailureBlock).map(hold => [hold.evidence.runId, hold.evidence.nativeFailureBlock]))
      .toEqual([[first!.id, { runId: second.runId, statusVersion: Number(blocked.statusVersion) }]]);
    return { ...second, first: first!.id };
  }

  realProcessIt.each(SERVERS.flatMap(([servers, shared]) => [0, 90].map(minutes => [minutes, servers, shared] as const)))("the second start's task goes on by itself, %s minutes after the first one fell (%s)", async (minutes, _servers, shared) => {
    const { issueId, runId } = await twoFalls(minutes, shared);
    expect(await go(runId)).toMatchObject({ kind: "continued" });
    expect((await task(issueId)).status).toBe("todo");
  }, 60_000);

  realProcessIt.each(SERVERS)("a Blocked that a person set afterwards stays, whatever the note says (%s)", async (_servers, shared) => {
    const { db, companyId, owner } = box.current(), { issueId, runId } = await twoFalls(5, shared);
    for (const status of ["in_progress", "blocked"] as const) await issueService(db).update(issueId, { companyGuard: companyId, actorUserId: owner, status });
    expect(await go(runId)).toMatchObject({ kind: "person_owned", reason: "blocked_by_another_decision" });
    expect((await task(issueId)).status).toBe("blocked");
  }, 60_000);

  realProcessIt.each(SERVERS)("a block that is noted for another run stays that run's (%s)", async (_servers, shared) => {
    const { db } = box.current(), { issueId, runId, first } = await twoFalls(5, shared);
    const [hold] = (await holds(issueId)).filter(row => row.evidence.nativeFailureBlock);
    await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence, nativeFailureBlock: { ...hold!.evidence.nativeFailureBlock as object, runId: first } } }).where(and(eq(issueRecoveryActions.id, hold!.id)));
    expect(await go(runId)).toMatchObject({ kind: "person_owned", reason: "blocked_by_another_decision" });
    expect((await task(issueId)).status).toBe("blocked");
  }, 60_000);
});
