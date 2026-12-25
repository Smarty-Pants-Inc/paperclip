import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { authUsers, companyMemberships, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { attentionService } from "../services/attention.js";
import { assignedWorkSweep } from "../services/recovery/assigned-work-sweep.js";
import { createAutomaticFollowUpPacing } from "../services/recovery/automatic-follow-up-pacing.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { advanceStoredTime } from "./helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

const preparationFault = vi.hoisted(() => ({
  current: null as null | { runId: string; phase: string; act: () => Promise<void> },
  always: null as null | (() => Promise<void>),
}));
vi.mock("../services/heartbeat/preparation-timing.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/heartbeat/preparation-timing.js")>();
  return {
    createHeartbeatPreparationTiming: (runId: string) => {
      const timing = actual.createHeartbeatPreparationTiming(runId);
      return (async (phase, work) => {
        const fault = preparationFault.current;
        if (fault?.runId === runId && fault.phase === phase) {
          preparationFault.current = null;
          await fault.act();
        }
        if (phase === "workspace_selection") await preparationFault.always?.();
        return timing(phase, work);
      }) as typeof timing;
    },
  };
});

// Fork: the twin of heartbeat-same-run-retry-release.test.ts "does not hold the run for the rest of its lease". That case asks for the words
// "Press Retry" while the server still tries by itself, and ends there. Here the words are true: the next start comes without a person, and
// a person who presses Retry before it gets one run, not two.
describeEmbeddedPostgres("a task whose resumed run and its successor could not be set up", () => {
  const fixture = nativeRestartFixture();

  async function interruptedRetry(label: string) {
    const f = await fixture.seedRun(label);
    const { companyId, agentId } = fixture.current;
    await instanceSettingsService(f.db).updateExperimental({ enableNativeRunner: true });
    const userId = randomUUID();
    await f.db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await f.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    const execution = buildNativeExecutionInput({ companyId, agentId, runId: f.runId,
      issue: { id: f.issueId, identifier: label, title: "Continue after an interrupted start", description: null, workMode: "standard" },
      taskPrompt: "Continue the original task.", provider: "codex",
      workspace: { id: f.runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: f.native.normalizedSessionId, runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Resume", criteria: [{ id: "objective", requirement: "Resume the session" }] } } });
    const identity = { companyId, issueId: f.issueId, runId: f.runId, agentId, sessionId: f.native.normalizedSessionId };
    await f.db.update(heartbeatRuns).set({ status: "running", responsibleUserId: userId, completionContractId: null,
      completionContractSha256: null, runnerProfileJson: { ...f.preparedProfile, nativeExecutionInput: execution,
        sessionCheckpoint: { identity, providerSessionId: "original-provider" } } }).where(eq(heartbeatRuns.id, f.runId));
    await f.db.update(nativeRunFinalizations).set({ phase: "retryable_failure", attempt: 1, nextAttemptAt: new Date(0),
      leaseOwner: null, leaseExpiresAt: null, recoveryState: "resuming_session", failureCode: "native_session_interrupted",
      failureDetail: { recoveryMode: "exact_checkpoint_resume", originalFailureCode: "native_session_interrupted" } })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    return { ...f, userId };
  }

  it.each([
    { phase: "workspace_selection", next: "the server by itself" }, { phase: "run_output", next: "the server by itself" },
    { phase: "workspace_selection", next: "a person's Retry" }, { phase: "run_output", next: "a person's Retry" },
  ])("lets go of the run, asks nobody, and is started once more by $next ($phase)", async ({ phase, next }) => {
    const f = await interruptedRetry(`SAME-RUN-AGAIN-${phase.replace("_", "-").toUpperCase()}-${next.startsWith("the") ? "SERVER" : "PERSON"}`);
    const { companyId } = fixture.current;
    let faulted = false;
    preparationFault.current = { runId: f.runId, phase, act: async () => {
      faulted = true;
      await f.db.update(heartbeatRuns).set({ runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb)
        || jsonb_build_object('nativeWorkspaceSync', jsonb_build_object('schema', 'paperclip.native-workspace-sync/v3',
          'state', 'prepared', 'descriptorSha256', ${"d".repeat(64)}::text, 'baselineSha256', ${"b".repeat(64)}::text,
          'finalHostSha256', null, 'workspaceId', ${randomUUID()}::text, 'leaseId', ${randomUUID()}::text,
          'providerLeaseId', ${randomUUID()}::text, 'remoteCwd', '/work', 'resourceDisposition', 'destroy'))` })
        .where(eq(heartbeatRuns.id, f.runId));
      throw new Error("The sandbox did not answer");
    } };
    const backendFactory = vi.fn(() => { throw new Error("Provider session requested"); });
    const heartbeat = heartbeatService(f.db, { nativeSessionBackendFactory: backendFactory });
    try {
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await heartbeat.drainActiveRunExecutions();
    } finally {
      preparationFault.current = null;
      await heartbeat.drainActiveRunExecutions();
    }
    expect(faulted).toBe(true);
    expect(backendFactory).not.toHaveBeenCalled();
    const [run] = await f.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const [owner] = await f.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    expect({ status: run.status, phase: owner.phase, leaseOwner: owner.leaseOwner, leaseExpiresAt: owner.leaseExpiresAt })
      .toEqual({ status: "failed", phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null });
    expect(run.error).toContain("The sandbox did not answer");

    const followUpStarts = vi.fn(async () => { throw new Error("The sandbox still did not answer"); });
    preparationFault.always = followUpStarts;
    try {
      for (let pass = 0; pass < 4; pass += 1) {
        await settleUnrecoverableExecutions(f.db);
        await deliverReconciledExecutions(f.db, heartbeat.wakeup);
        await heartbeat.reconcileStrandedAssignedIssues();
        await heartbeat.checkAssignedWorkInvariant({ companyId, issueId: f.issueId });
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
      }
    } finally {
      preparationFault.always = null;
    }
    expect(followUpStarts).toHaveBeenCalledTimes(1);
    const successors = await f.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, f.runId),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${f.runId}`));
    expect(successors).toHaveLength(1);
    const [task] = await f.db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status).toBe("blocked");
    const holds = await f.db.select({ status: issueRecoveryActions.status, nextAction: issueRecoveryActions.nextAction }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.status, "active")));
    expect(holds.map(hold => hold.nextAction)).toEqual([expect.stringMatching(/tries again automatically|starts automatically/)]);
    const cards = async () => (await attentionService(f.db).list(companyId, { userId: f.userId, view: "all" })).items
      .filter(item => item.sourceKind === "recovery_action").length;
    expect(await cards()).toBe(0);

    // Twenty minutes later the server's own sweep looks again. The sandbox answers now.
    await advanceStoredTime(f.db, 20 * 60_000);
    const sweep = () => assignedWorkSweep(f.db, { enqueueWakeup: heartbeat.wakeup, pacing: createAutomaticFollowUpPacing() }).checkIssue({ companyId, issueId: f.issueId });
    const byPerson = next === "a person's Retry";
    if (byPerson) {
      const receipt = await requestTaskRetry({ db: f.db, companyId, issueId: f.issueId, actorId: f.userId, actorSource: "session",
        idempotencyKey: randomUUID(), observedRunId: successors[0]!.id });
      expect(receipt).toMatchObject({ accepted: true });
      // The sweep's look falls between the person's Retry and its run, and leaves it alone.
      expect((await sweep())?.outcome).not.toBe("repaired");
      await heartbeat.resumeTaskRetry(companyId, receipt.requestId!);
    } else expect(await sweep()).toMatchObject({ outcome: "repaired" });
    await deliverReconciledExecutions(f.db, heartbeat.wakeup);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    // Nor does the sweep's next look add a second one.
    if (byPerson) expect((await sweep())?.outcome).not.toBe("repaired");
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    expect(backendFactory).toHaveBeenCalledTimes(1);
    const started = await f.db.select({ id: heartbeatRuns.id, by: heartbeatRuns.invocationSource, wake: sql<string>`${heartbeatRuns.contextSnapshot}->>'wakeReason'` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
        ne(heartbeatRuns.id, f.runId), ne(heartbeatRuns.id, successors[0]!.id)));
    expect(started, "exactly one run").toHaveLength(1);
    expect(started[0]!.wake === "task_retry", `started by ${JSON.stringify(started[0])}`).toBe(byPerson);
    // This provider refuses every start. Close the task, so that the next case doesn't meet its tries.
    await f.db.update(issues).set({ status: "done", executionRunId: null }).where(eq(issues.id, f.issueId));
  }, 90_000);
});
