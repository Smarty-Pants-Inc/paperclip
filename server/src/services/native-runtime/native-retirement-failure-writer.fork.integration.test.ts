import { randomUUID } from "node:crypto";
import { chmod, mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns,
  issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt, stopOwnedProcessGroup }
  from "../../__tests__/helpers/native-restart.js";
import { registerRunnerPrpAuthority } from "../../realtime/runner-prp-ws.js";
import { createNativeSessionBackend, createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { ensureFreshContinuation, freshContinuationKeepsSession, nativeSessionUntouchedBySourceRun } from "../fresh-continuation-fallback.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../heartbeat.js";
import { closeWarmNativeSessionsForEnvironment, idleWarmNativeSessionOwners } from "./native-session-executor.js";

// Real heartbeat, Runner, PRP and local protocol provider. The fault is on disk, not in the backend or the run row.
function localRunner(db: Db, root: string, transports: ReturnType<typeof createRunnerdCodexTransport>[]):
  NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  return execution => {
    const { companyId, runId } = execution.binding;
    const ready = (async () => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const normalizedSessionId = execution.session.normalizedSessionId!;
      const directory = join(root, normalizedSessionId);
      const home = join(directory, "home");
      await mkdir(home, { recursive: true });
      const resultFile = join(directory, "result.json");
      const { revision, criteria } = execution.completionContract.contract;
      await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
        summary: "Completed the task.", completionClaim: { contractRevision: revision, objectiveSatisfied: true,
          criteria: criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
      const environment = { CODEX_HOME: home, PATH: process.env.PATH };
      const launch = () => {
        const bundle = createRunnerdCodexTransport({
          runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodexAppServer,
          codexArgs: ["--state-file", join(directory, "provider.json"), "--durable-turn-ids", "--terminal-result-file", resultFile],
          stateDirectory: directory, environment, sourceCodexHome: home,
          ...("runtimeContext" in execution ? { runtimeContext: execution.runtimeContext, runnerRuntimeContext: execution.runtimeContext } : {}),
          lifecyclePolicy: execution.session.lifecyclePolicy,
          prpIdentity: { runnerInstanceId: run!.runnerInstanceId!, environmentLeaseId: `lease-${normalizedSessionId}`,
            normalizedSessionId, runId, turnId: randomUUID(), itemId: randomUUID() },
          controlPlaneRegistration: authority => registerRunnerPrpAuthority({ companyId, runId, authority }),
        });
        transports.push(bundle);
        return bundle.transport;
      };
      return createNativeSessionBackend(execution, { runnerInstanceId: run!.runnerInstanceId!, environment, codexTransportFactory: launch });
    })();
    return {
      descriptor: async () => (await ready).descriptor(),
      openSession: async input => (await ready).openSession(input),
      recoverSession: async (snapshot, options) => (await ready).recoverSession!(snapshot, options),
    };
  };
}

describeEmbeddedPostgres("retirement failure at the heartbeat boundary", () => {
  const fixture = nativeRestartFixture();
  realProcessIt.each(["untouched", "started", "work receipt", "retry stopped"])("a warm owner cannot retire: %s", async work => {
    const { companyId, agentId, temporary, runtimeRoot } = fixture.current;
    const db = createDb(temporary.connectionString);
    const owner = randomUUID(), issueId = randomUUID();
    const transports: ReturnType<typeof createRunnerdCodexTransport>[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: localRunner(db, runtimeRoot, transports) });
    await db.insert(authUsers).values({ id: owner, name: "Member", email: `${owner}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner, membershipRole: "owner", status: "active" });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    const cwd = join(runtimeRoot, issueId);
    await mkdir(cwd);
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex", model: "test-model", cwd,
      lifecycleMode: "warm", idleTimeoutMs: 120_000 } }).where(eq(agents.id, agentId));
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep the saved turn", status: "in_progress", workMode: "standard",
      responsibleUserId: owner, assigneeAgentId: agentId,
      workspaceSelection: { version: 1, source: "explicit", selection: { kind: "task_directory" } } });
    async function wake(refreshTools: boolean) {
      const wake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, refreshTools } });
      expect(wake).not.toBeNull();
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake!.id));
      return run!;
    }
    const pointer = async () => (await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId)))[0];
    const prior = await wake(false);
    expect(prior.status, prior.error ?? "opening turn").toBe("succeeded");
    const warm = idleWarmNativeSessionOwners().find(row => row.runId === prior.id);
    expect(warm?.environmentId).toBeTruthy();
    const journal = join(runtimeRoot, prior.nativeSessionId!, "control-plane");
    try {
      expect((await pointer())?.lastRunId).toBe(prior.id);
      await chmod(journal, 0o500);
      await db.update(issues).set({ status: "todo", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
      const failed = await wake(true);
      expect(failed, failed.error ?? "retirement").toMatchObject({ status: "failed", runtimeMode: "native",
        errorCode: "native_predecessor_retirement_unproven", resultJson: { executionRecovery: { providerWorkStarted: false } } });
      if (work === "untouched") {
        const saved = await pointer();
        expect.soft(saved?.lastRunId).toBe(prior.id);
        expect.soft(saved?.sessionParamsJson?.sessionId).toBe(prior.nativeSessionId);
      } else if (work === "started") {
        // A turn from an earlier attempt must veto reuse even when the last attempt failed in preparation.
        const [start] = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, prior.id),
          eq(heartbeatRunEvents.eventType, "turn.started")));
        const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, failed.id));
        await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: failed.id, seq: Math.max(...events.map(row => row.seq)) + 1,
          eventType: start!.eventType, payload: start!.payload });
      } else {
        // Recovery may find a later receipt even when there is no accepted-turn event.
        const receipt = work === "work receipt" ? { executionRecovery: { providerWorkStarted: true } }
          : { retirementRetryStop: { requestedAt: new Date().toISOString(), userId: owner } };
        await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify(receipt)}::jsonb` })
          .where(eq(heartbeatRuns.id, failed.id));
      }
      const source = { companyId, runId: failed.id };
      expect.soft(await nativeSessionUntouchedBySourceRun(db, source)).toBe(work === "untouched");
      const decision = await ensureFreshContinuation(db, { ...source, trigger: "recovery_refused",
        now: new Date(failed.finishedAt!.getTime() + 20 * 60_000) });
      expect(decision).toMatchObject({ kind: "continued", delivery: "recorded" });
      if (decision.kind !== "continued") return;
      const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, decision.recoveryActionId));
      expect(freshContinuationKeepsSession(action!.evidence)).toBe(work === "untouched");
    } finally {
      await chmod(journal, 0o700);
      await closeWarmNativeSessionsForEnvironment({ db, environmentId: warm!.environmentId!, ownerRunId: prior.id,
        reason: "fixture cleanup", forceStopUnsettled: true });
      // The denied journal can keep the owner fenced even after write access returns.
      for (const bundle of transports) await stopOwnedProcessGroup(bundle.evidence().runnerPid, runtimeRoot);
    }
  }, 60_000);
});
