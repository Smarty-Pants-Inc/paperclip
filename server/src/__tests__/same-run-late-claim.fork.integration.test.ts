import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, authUsers, companyMemberships, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { claimNativeSessionResumptions } from "../services/native-runtime/native-finalization-reconciler.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { reconcileRetainedWorkspaces } from "../services/workspace-recovery.js";
import { advanceStoredTime } from "./helpers/advance-stored-time.js";
import { leasedTaskWorkspace } from "./helpers/leased-task-workspace.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

// Recovery sweeps all the agent's tasks. Give each order a separate database,
// agent and dispatch observer so another case cannot run this continuation.
for (const slot of ["free", "busy"] as const) describeEmbeddedPostgres(`workspace continuation with the agent slot ${slot}`, () => {
  const fixture = nativeRestartFixture();
  it("keeps the retry claim until the save can be recorded and supplies the files to its own successor", async () => {
    const { companyId, agentId } = fixture.current;
    const { db, issueId, runId, native, preparedProfile } = await fixture.seedRun("LATE-CLAIM");
    const userId = randomUUID();
    await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    const targets = new Map<string, AdapterSandboxExecutionTarget>();
    const workspace = await leasedTaskWorkspace(db, targets, { companyId, agentId, issueId, runId });
    const sandbox = workspace.environmentRuntime.getDriver("sandbox")!;
    const runtime = environmentRuntimeService(db, { drivers: [workspace.environmentRuntime.getDriver("local")!, {
      ...sandbox,
      execute: ({ lease, command, args, cwd, env, stdin, timeoutMs }) =>
        targets.get(lease.id)!.runner!.execute({ command, args, cwd, env, stdin, timeoutMs }),
    }] });
    const source = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
    const owner = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
    const successors = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${runId}`));
    const claims: string[] = [];
    const openings: string[] = [];
    const heartbeat = heartbeatService(db, {
      beforeRunAttempt: async id => { if (id !== runId) claims.push(id); },
      beforeChatControlRecoveryCheck: async input => {
        if (input.stage !== "dispatch" || input.issueId !== issueId || input.runId === runId) return;
        openings.push(input.runId);
        await heartbeat.cancelRun(input.runId, "Stop at the native dispatch boundary");
      },
    });
    try {
      const execution = buildNativeExecutionInput({ companyId, agentId, runId,
        issue: { id: issueId, identifier: "LATE-CLAIM", title: "Continue with saved work", description: null, workMode: "standard" },
        taskPrompt: "Continue the original task.", provider: "codex", normalizedSessionId: native.normalizedSessionId,
        workspace: { id: runId, cwd: workspace.host, repoUrl: null, repoRef: null, branchName: null }, runtimeContext: nativeRuntimeContextFixture(),
        completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Resume", criteria: [{ id: "objective", requirement: "Resume the session" }] } } });
      await db.update(heartbeatRuns).set({ responsibleUserId: userId, completionContractId: null, completionContractSha256: null,
        runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution, sessionCheckpoint: {
          identity: { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId }, providerSessionId: "original-provider" } } }).where(source);
      await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", attempt: 1, nextAttemptAt: new Date(0),
        recoveryState: "resuming_session", failureCode: "native_session_interrupted",
        failureDetail: { recoveryMode: "exact_checkpoint_resume", originalFailureCode: "native_session_interrupted" } }).where(owner);
      const [claim] = await claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: "worker" });
      expect(claim?.runId).toBe(runId);
      await workspace.prepare();
      const [run] = await db.select().from(heartbeatRuns).where(source);
      await db.execute(sql`create function reject_workspace_record() returns trigger language plpgsql as $$
        begin if new.action = 'issue.workspace_recovery_required' then raise exception 'workspace record rejected'; end if; return new; end $$`);
      await db.execute(sql`create trigger reject_workspace_record before insert on activity_log for each row execute function reject_workspace_record()`);
      await expect(preserveNativeFailedWorkspace(db, run!, { allowPreterminal: true, resumeClaim: claim }))
        .rejects.toMatchObject({ cause: { message: "workspace record rejected" } });
      const [held] = await db.select().from(nativeRunFinalizations).where(owner);
      expect(held).toMatchObject({ phase: "observed", leaseOwner: claim!.leaseOwner });
      expect(await successors()).toHaveLength(0);
      await db.execute(sql`drop function reject_workspace_record() cascade`);
      await advanceStoredTime(db, held!.leaseExpiresAt!.getTime() - Date.now() + 1_000);
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await heartbeat.drainActiveRunExecutions();
      // The late order keeps the only slot occupied through the first drain.
      const [busy] = slot === "busy" ? await db.insert(heartbeatRuns).values({ companyId, agentId,
        invocationSource: "on_demand", status: "running", startedAt: new Date() }).returning() : [];
      await settleUnrecoverableExecutions(db);
      await Promise.all(await reconcileRetainedWorkspaces(db, runtime, heartbeat.resumeRemoteStopComments, true) ?? []);
      // Workspace recovery completed the save. Disposition can now continue the task.
      await settleUnrecoverableExecutions(db);
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.reconcileStrandedAssignedIssues();
      await heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const rows = await successors();
      expect(rows).toHaveLength(1);
      const successorId = rows[0]!.id;
      if (busy) {
        // Draining active work does not claim queued work. Release capacity and
        // run the real queue again, without advancing unrelated clocks.
        expect(rows[0]!.status).toBe("queued");
        expect(claims).toEqual([]);
        expect(openings).toEqual([]);
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
          .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, busy.id)));
        await heartbeat.resumeQueuedRunsForAgent(companyId, agentId);
        await heartbeat.drainActiveRunExecutions();
      }
      expect(claims).toEqual([successorId]);
      expect(openings).toEqual([successorId]);
      const settled = await successors();
      expect(settled).toMatchObject([{ id: successorId }]);
      const input = settled[0]!.runnerProfileJson?.nativeExecutionInput as typeof execution;
      expect(input.workspace.cwd).toBe(workspace.host);
      expect(await readFile(join(input.workspace.cwd!, "saved.txt"), "utf8")).toBe("finished work\n");
    } finally {
      await heartbeat.drainActiveRunExecutions();
      await workspace.cleanup();
    }
  }, 90_000);
});
