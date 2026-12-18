import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { mkdtemp } from "node:fs/promises";
import { join } from "node:path";
import { agents, agentWakeupRequests, authUsers, budgetReservations, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterEach, expect, it, vi } from "vitest";
import { closeHttpListenerForShutdown } from "../shutdown.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, isProcessRunAdmissionClosed, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { isRunHandedOffForShutdown } from "../services/heartbeat/shutdown-handoff.js";
import { legacyControllerBootId, legacyControllerLeaseHeldByThisController } from "../services/legacy-controller-lease.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a controller stops between claim and native execution", () => {
  const ctx = useEmbeddedPostgres("paperclip-claimed-drain-");
  afterEach(() => {
    registerRunStartHandover(null);
    resetProcessRunAdmissionForTests();
    vi.unstubAllEnvs();
  });

  it.each(["before preparation", "during workspace realization", "before provider dispatch", "no shutdown"] as const)("issue assignment: %s", async point => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const db = ctx.db;
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Graceful drain");
    const agentId = randomUUID(), issueId = randomUUID();
    const cwd = await mkdtemp(join(process.env.PAPERCLIP_HOME!, "claimed-workspace-"));
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-6.1-sol", homeMode: "preconfigured", cwd } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Assignment", status: "todo", assigneeAgentId: agentId,
      responsibleUserId: userId });
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    const handover = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => !isProcessRunAdmissionClosed() });
    registerRunStartHandover(handover);
    const server = createServer();
    const stages: string[] = [];
    const runtime = environmentRuntimeService(db);
    const worker = heartbeatService(db, {
      beforeRunAttempt: async id => {
        const [claim] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
        if (claim?.status === "running" && claim.executionStage === "preparing" && claim.controllerBootId === legacyControllerBootId)
          stages.push("claimed");
        if (point === "before preparation") await signal();
      },
      environmentRuntime: { ...runtime, realizeWorkspace: async input => {
        stages.push("realize");
        // Hold the actual workspace operation open across the signal, not across a timer.
        if (point === "during workspace realization") await signal();
        return runtime.realizeWorkspace(input);
      } },
      beforeChatControlRecoveryCheck: async ({ stage }) => {
        if (point === "before provider dispatch" && stage === "dispatch") await signal();
      },
      nativeSessionBackendFactory: () => {
        stages.push("native start");
        throw new Error("Stop the test at the provider boundary");
      },
    });
    async function signal() {
      stages.push("SIGTERM");
      const early = worker.handOffNativeRunsForShutdown("SIGTERM");
      await closeHttpListenerForShutdown({ server, signal: "SIGTERM", log: console, servesLiveRunsUntilRunDrain: true,
        closeRunAdmission: closeProcessRunAdmission });
      await handover.release();
      await early;
    }
    try {
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      await handover.begin();
      expect(handover.admitsDispatch()).toBe(true);
      const scheduled = await worker.wakeup(agentId, { source: point === "before provider dispatch" ? "automation" : "assignment",
        triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId }, contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
      expect(scheduled).not.toBeNull();
      await worker.resumeQueuedRunsForAgent(companyId, agentId);
      await worker.drainActiveRunExecutions();
      const runId = scheduled!.id;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(errors).toEqual([]);
      if (point === "no shutdown") {
        expect(stages, run?.errorCode ?? "no provider dispatch").toEqual(["claimed", "realize", "native start"]);
        return;
      }
      expect(stages).toEqual(point === "before preparation" ? ["claimed", "SIGTERM"] : ["claimed", "realize", "SIGTERM"]);
      if (point === "before provider dispatch") {
        expect(run).toMatchObject({ runtimeMode: "native", status: "running", errorCode: null, finishedAt: null });
        expect(run?.usageJson?.budgetDispatch ?? {}).not.toHaveProperty("handedOffAt");
        expect(await db.select({ state: budgetReservations.state }).from(budgetReservations)
          .where(eq(budgetReservations.runId, runId))).toEqual([{ state: "held" }]);
        const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        expect(owner).toMatchObject({ phase: "observed", resultId: null, recoveryState: "awaiting_runner_reattach" });
        return;
      }
      expect(run).toMatchObject({ runtimeMode: "legacy", errorCode: null, finishedAt: null });
      expect(await db.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, runId))).toEqual([]);
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      if (point === "before preparation") {
        expect(run).toMatchObject({ status: "queued", startedAt: null, controllerBootId: null, executionStage: null });
        expect(issue?.executionRunId).toBeNull();
        const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, run!.wakeupRequestId!));
        expect(wake).toMatchObject({ status: "queued", claimedAt: null, runId });
      } else {
        expect(run).toMatchObject({ status: "running", executionStage: "preparing", controllerBootId: legacyControllerBootId });
        expect(issue?.executionRunId).toBe(runId);
        expect(isRunHandedOffForShutdown(runId)).toBe(true);
        expect(await legacyControllerLeaseHeldByThisController(db, { companyId, runId })).toBe(false);
      }
    } finally {
      await worker.drainActiveRunExecutions();
      await handover.stop();
      await coordinator.stop();
      if (server.listening) await new Promise<void>(resolve => server.close(() => resolve()));
    }
  }, 60_000);
});
