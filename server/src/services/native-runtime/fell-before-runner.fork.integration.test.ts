// Fork: a start that fell before it had asked for a Runner took nothing from the conversation, so he goes on in it. Each start
// falls for real and goes through the real end of its run. Only the model and the provider's edge are stand-ins.
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agentTaskSessions, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import * as wakeComments from "./current-wake-comments.js";
import { NativeCheckpointResumeRefusedError } from "./native-checkpoint-resume-stop.js";
import * as leases from "./native-execution-lease.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import * as toolTrace from "./native-tool-trace.js";
import * as preTurn from "./pre-turn-session.js";

const WORDS = "Check April too.", AGAIN = "And May, please.", gone = new Error("The connection went away");
const beside = () => vi.spyOn(wakeComments, "resolveCurrentWakeCommentsBinding").mockRejectedValueOnce(gone);
const falls: Record<string, () => unknown> = { "beside the Runner of the turn before": beside,
  "right after its claim": () => vi.spyOn(leases, "startNativeSessionExecutionLeaseRenewal").mockImplementationOnce(() => { throw gone; }),
  "before any claim": () => vi.spyOn(toolTrace, "createNativeToolTrace").mockImplementationOnce(() => { throw gone; }) };

describeEmbeddedPostgres("a start that falls before it has asked for a Runner", () => {
  const fixture = nativeRestartFixture(), boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  objectStorage(fixture);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) resetBacklogContinuationPacingForTests((t = await refusingSandboxTask(fixture)).db); });
  afterEach(async () => { vi.restoreAllMocks(); await t?.close(); });

  async function fallen(fall: () => unknown) {
    const [first] = await t.wake();
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .map(row => row.status), { timeout: 15_000, message: first!.error ?? "first turn" }).toContain("current");
    // The save reopens the allocation at the folder recorded by the writer.
    t.provider.reopenRecordedFolder = true;
    fall();
    await t.say(WORDS);
    return { first: first!, source: { companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, runId: (await t.drain())[1]!.id } };
  }
  /** The server's own periodic work until her words have their answer. Its clock runs ahead, but never past a save at work. */
  async function answered(words: string) {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    const [owner] = await t.runs();
    for (let n = 0, end = Date.now() + 90_000; Date.now() < end && !((await t.runs()).at(-1)!.status === "succeeded" && await t.heard(words)); n++) {
      const later = new Date(Date.now() + n * 20_000);
      // The disposition clock doesn't drive the file worker, lease cleanup or
      // the first turn's ten-minute idle timer. Never close the receiver.
      if (n * 20_000 === 600_000) await closeWarmNativeSessionsForEnvironment({ db: t.db,
        environmentId: t.environmentId, ownerRunId: owner!.id, reason: "idle expiry" });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
        '{systemRecovery,nextAttemptAt}', '0'::jsonb)` }).where(sql`${issueRecoveryActions.sourceIssueId} = ${t.issueId}
        and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled','awaiting_evidence')
        and ${issueRecoveryActions.evidence}#>'{systemRecovery,nextAttemptAt}' <= to_jsonb(${later.getTime()}::bigint)`);
      // The reaper starts these jobs without waiting for them. Join them here first.
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(later).then(t.drain);
    }
    const runs = await t.runs(), alive = [...t.boxes.values()].map(box => box.runners()), seen = JSON.stringify([alive, await t.opens(), ...runs.map(run => [run.status, run.errorCode, run.nativeSessionId, run.error])]);
    process.stdout.write(`CONVERSATION ${seen}\n`);
    expect.soft(runs.at(-1)!.status, seen).toBe("succeeded");
    expect.soft(await t.heard(WORDS), "her first words reach him once").toBe(1);
    expect.soft(alive.reduce((sum, runners) => sum + runners, 0), "never two at work").toBeLessThanOrEqual(1);
    return { runs, seen };
  }

  boxIt.each(Object.keys(falls).flatMap(when => ["she writes again", "the server goes on", "no stop is ever confirmed"].map(how => [when, how] as const)))(
    "falls %s: %s", async (when, how) => {
    const provider = t.pluginWorkerManager, call = provider.call, stops = how !== "no stop is ever confirmed";
    if (!stops) provider.call = ((...ask: Parameters<typeof call>) => ask[1] === "environmentStopLease"
      ? Promise.reject(new Error("boat_stop_unconfirmed")) : call(...ask)) as typeof call;
    const { first, source } = await fallen(falls[when]!);
    expect.soft(await preTurn.preTurnRetrySession(t.db, source), "kept, and the fallen start isn't the last writer").toMatchObject({ lastRunId: first.id });
    if (how === "she writes again") await t.say(AGAIN);
    const { runs, seen } = await answered(how === "she writes again" ? AGAIN : WORDS), known = (await t.turns()).map(turn => turn.before);
    if (stops) expect([runs.at(-1)!.nativeSessionId, known], seen).toEqual([first.nativeSessionId, known.map((_, n) => n)]);
  }, 240_000);

  boxIt.each(["falls, too", "cannot open it"])("begins anew by itself when the start that got the conversation %s", async how => {
    const { first } = await fallen(() => how === "falls, too" ? beside().mockRejectedValueOnce(gone) : beside());
    if (how !== "falls, too") vi.spyOn(preTurn, "assertPreTurnRetrySession").mockRejectedValueOnce(
      new NativeCheckpointResumeRefusedError("pi_history_checkpoint_stale", "pi_history_checkpoint_stale: session is older"));
    const { runs, seen } = await answered(WORDS);
    expect(runs[2], seen).toMatchObject({ status: "failed", errorCode: "native_session_interrupted", nativeSessionId: first.nativeSessionId });
    expect(runs[3]?.nativeSessionId, seen).not.toBe(first.nativeSessionId);
  }, 240_000);

  boxIt("keeps nothing without the proof, or when the receiver could only refuse", async () => {
    const { source } = await fallen(beside), id = source.runId; type Tx = Parameters<Parameters<typeof t.db.transaction>[0]>[0];
    const set = (values: Record<string, unknown>) => (tx: Tx) => tx.update(nativeRunFinalizations).set(values).where(eq(nativeRunFinalizations.runId, id));
    const cases: Record<string, (tx: Tx) => PromiseLike<unknown>> = { "as it fell": async () => {},
      "without the server's word": set({ failureDetail: sql`${nativeRunFinalizations.failureDetail} - 'noRunnerAskedFor' - 'beforeFirstTurn'` }),
      "a second attempt": set({ attempt: 2 }),
      "another server took it over": set({ controllerGeneration: 2 }),
      "a process was asked for": tx => tx.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: id, seq: 9_000,
        eventType: "native.process_start_requested", payload: {} }),
      "the pointer names the fallen start": tx => tx.update(agentTaskSessions).set({ lastRunId: id }).where(eq(agentTaskSessions.taskKey, t.issueId)),
      "the start before it has no proof": tx => tx.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, runtime_mode, native_issue_id, created_at)
        select company_id, agent_id, 'failed', 'native', native_issue_id, created_at - interval '1 millisecond' from ${heartbeatRuns} where id = ${id}`) };
    for (const [name, change] of Object.entries(cases)) await t.db.transaction(async tx => {
      await change(tx);
      expect.soft(await preTurn.preTurnRetrySession(tx, source) !== null, name).toBe(name === "as it fell");
      throw gone;
    }).catch(error => { if (error !== gone) throw error; });
  }, 120_000);
});
