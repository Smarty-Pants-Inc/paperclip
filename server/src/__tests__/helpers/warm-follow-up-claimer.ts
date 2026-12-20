import { agentTaskSessions, createDb, heartbeatRuns } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { currentControllerProcess } from "../../services/controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { processRunDispatch } from "../../services/heartbeat/process-run-dispatch.js";
import { findNativeSessionResumeRun } from "../../services/native-runtime/native-session-resume.js";
import { predecessorWarmOwner } from "../../services/native-runtime/native-restart-recovery.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";

// A separate process is a real controller boot, not an override of the process-global identity. Only the
// parent has the disposable test database URL. Stop at the committed claim, before any provider can start.
async function start(databaseUrl: string) {
  const db = createDb(databaseUrl);
  const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
  const starts = createRunStartHandover({ db, coordinator, canDispatch: () => true, crossProcessWork: true });
  registerRunStartHandover(starts);
  await starts.ready;
  await starts.begin();
  if (!starts.isReady()) throw new Error("controller not ready");
  const dispatch = processRunDispatch(db)!;
  const end = Promise.withResolvers<void>();
  const heartbeat = heartbeatService(db, { beforeRunAttempt: () => end.promise });
  const work = heartbeat.registerRunDispatchWork(coordinator, () => true);
  await work.ready;
  const identity = await currentControllerProcess();
  const { bootId } = identity;
  process.on("message", async (command: { companyId: string; agentId: string; runId: string; stop?: boolean }) => {
    try {
      if (command.stop) {
        await work.stop();
        await starts.stop();
        await coordinator.stop();
        end.resolve();
        await heartbeat.drainActiveRunExecutions();
        await db.$client.end();
        process.disconnect();
        return;
      }
      const { companyId, agentId, runId } = command;
      // Expose the five-second lease renewal race by waiting through one renewal before the deferral query.
      await new Promise(resolve => setTimeout(resolve, 6_000));
      await heartbeat.resumeQueuedRunsAfterDrain({ companyId, agentId });
      const [row] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      // At the executor boundary use the saved pointer, native resume selector and owner wait check, not
      // the boot we expected to win. A cross-controller claim must actually encounter this predecessor.
      let sourceRunId: string | null = null, waitingOn: string | null = null;
      if (row?.controllerBootId === bootId && row.issueId && row.status === "running") {
        const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
          eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, row.issueId)));
        const sessionId = pointer?.sessionParamsJson?.sessionId;
        if (typeof sessionId === "string") {
          const source = await findNativeSessionResumeRun(db, { companyId, agentId, issueId: row.issueId, normalizedSessionId: sessionId,
            currentRunId: runId, beforeCreatedAt: row.createdAt });
          sourceRunId = source?.id ?? null;
          const checkpoint = source?.runnerProfileJson.sessionCheckpoint as { providerSessionId?: string } | undefined;
          const owner = await predecessorWarmOwner(db, { ...row, nativeSessionId: sessionId, nativeIssueId: row.issueId },
            checkpoint?.providerSessionId, new Date());
          waitingOn = owner?.controllerBootId ?? null;
        }
      }
      process.send!({ bootId, claimed: row?.controllerBootId, status: row?.status, sourceRunId, waitingOn, nextAt: dispatch.nextAffinityAt() });
    } catch (error) { process.send!({ error: error instanceof Error ? error.message : "dispatch error" }); }
  });
  process.send!(identity);
}
process.once("message", (url: string) => void start(url).catch(error => {
  process.send!({ error: error instanceof Error ? error.message : "startup error" });
}));
