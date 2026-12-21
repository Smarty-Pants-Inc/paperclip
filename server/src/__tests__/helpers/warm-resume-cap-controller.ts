import { agentTaskSessions, controllerInstances, createDb, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { currentControllerProcess } from "../../services/controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { processRunDispatch } from "../../services/heartbeat/process-run-dispatch.js";
import { claimNativeSessionResumptions } from "../../services/native-runtime/native-finalization-reconciler.js";
import { deferNativeControllerRecovery, NativeControllerRecoveryWaitingError } from "../../services/native-runtime/native-controller-recovery.js";
import { predecessorWarmOwner, recordWarmSessionOwnerClosed } from "../../services/native-runtime/native-restart-recovery.js";
import { setOwnerProcessRssReaderForTests } from "../../services/native-runtime/native-resume-owner-cap.js";
import { findNativeSessionResumeRun } from "../../services/native-runtime/native-session-resume.js";
import { waitForLiveWarmSessionOwner } from "../../services/native-runtime/remote-warm-session-recovery.js";
import { createRunStartHandover, registerRunStartHandover } from "../../services/run-start-handover.js";
import { readTaskDrain, startTaskDrain, stopTaskDrain } from "../../services/task-admission.js";

// A separate process is a real controller boot with its own controllerBootId. The parent owns the disposable
// test database URL. The ordinary queued claim stops at the executor boundary before any provider work starts;
// the remaining commands drive the same product wait/defer/claim functions the executor uses on that boot.
async function start(databaseUrl: string) {
  const db = createDb(databaseUrl);
  const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
  let canDispatch = true;
  const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true,
    canDispatch: () => canDispatch && readTaskDrain(new Date()) === null });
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
  type Command =
    | { stop: true }
    | { canDispatch: boolean }
    | { meetWarmOwner: { companyId: string; agentId: string; issueId: string; runId: string; priorRunId: string } }
    | { closeWarmSession: { companyId: string; runId: string } }
    | { claimResumption: { companyId: string; runId: string; now?: string } }
    | { claimResumptions: { companyId: string; runIds: string[]; now?: string } }
    | { rssBytes: number | null }
    | { companyId: string; agentId: string; runId: string };
  process.on("message", async (command: Command) => {
    try {
      if ("stop" in command) {
        await work.stop();
        await starts.stop();
        await coordinator.stop();
        end.resolve();
        await heartbeat.drainActiveRunExecutions();
        await db.$client.end();
        process.disconnect();
        return;
      }
      if ("canDispatch" in command) {
        canDispatch = command.canDispatch;
        if (canDispatch) stopTaskDrain(); else startTaskDrain();
        // Wait on the handover's own write: a cleared lease while draining, a ready lease after resuming.
        let settled = false;
        for (const deadline = Date.now() + 12_000; Date.now() < deadline;) {
          if (canDispatch) settled = starts.isReady();
          else {
            const [row] = await db.select({ lease: controllerInstances.dispatchLeaseExpiresAt })
              .from(controllerInstances).where(eq(controllerInstances.bootId, bootId));
            settled = !row?.lease;
          }
          if (settled) break;
          await new Promise(resolve => setTimeout(resolve, 25));
        }
        if (!settled) throw new Error(`handover did not ${canDispatch ? "resume" : "clear"} its dispatch lease`);
        process.send!({ bootId, canDispatch });
        return;
      }
      if ("meetWarmOwner" in command) {
        const { companyId, agentId, issueId, runId, priorRunId } = command.meetWarmOwner;
        try {
          await waitForLiveWarmSessionOwner({
            db,
            execution: { binding: { companyId, agentId, issueId, runId } } as Parameters<typeof waitForLiveWarmSessionOwner>[0]["execution"],
            priorRunId,
            checkpointedAt: async () => null,
          });
          process.send!({ bootId, metWarmOwner: false, retryAt: null, waitingForOwner: null });
        } catch (error) {
          if (!(error instanceof NativeControllerRecoveryWaitingError)) throw error;
          await deferNativeControllerRecovery(db, {
            companyId, agentId, issueId, runId,
            retryAt: error.retryAt,
            ...(error.owner ? { waitingForOwner: error.owner } : {}),
          });
          process.send!({ bootId, metWarmOwner: true, retryAt: error.retryAt.toISOString(),
            waitingForOwner: error.owner ?? null });
        }
        return;
      }
      if ("closeWarmSession" in command) {
        const { companyId, runId } = command.closeWarmSession;
        await recordWarmSessionOwnerClosed(db, { companyId, runId, controllerBootId: bootId });
        process.send!({ bootId, closedBy: bootId });
        return;
      }
      if ("rssBytes" in command) {
        const bytes = command.rssBytes;
        setOwnerProcessRssReaderForTests(bytes === null ? null : () => bytes);
        process.send!({ bootId, rssBytes: bytes });
        return;
      }
      if ("claimResumption" in command) {
        const { companyId, runId, now } = command.claimResumption;
        const claims = await claimNativeSessionResumptions({
          db,
          runnerInstanceId: "default",
          runIds: [runId],
          now: now ? new Date(now) : undefined,
        });
        const [finalization] = await db.select({
          controllerBootId: nativeRunFinalizations.controllerBootId,
          leaseOwner: nativeRunFinalizations.leaseOwner,
          phase: nativeRunFinalizations.phase,
          nextAttemptAt: nativeRunFinalizations.nextAttemptAt,
        }).from(nativeRunFinalizations).where(and(
          eq(nativeRunFinalizations.companyId, companyId),
          eq(nativeRunFinalizations.runId, runId),
        ));
        process.send!({ bootId, claims, finalization: finalization ?? null });
        return;
      }
      if ("claimResumptions" in command) {
        const { companyId, runIds, now } = command.claimResumptions;
        const results = await Promise.all(runIds.map(async runId => {
          const claims = await claimNativeSessionResumptions({
            db,
            runnerInstanceId: "default",
            runIds: [runId],
            now: now ? new Date(now) : undefined,
          });
          const [finalization] = await db.select({
            controllerBootId: nativeRunFinalizations.controllerBootId,
            leaseOwner: nativeRunFinalizations.leaseOwner,
            phase: nativeRunFinalizations.phase,
            nextAttemptAt: nativeRunFinalizations.nextAttemptAt,
          }).from(nativeRunFinalizations).where(and(
            eq(nativeRunFinalizations.companyId, companyId),
            eq(nativeRunFinalizations.runId, runId),
          ));
          return { runId, claims, finalization: finalization ?? null };
        }));
        process.send!({ bootId, results });
        return;
      }
      const { companyId, agentId, runId } = command;
      await heartbeat.resumeQueuedRunsAfterDrain({ companyId, agentId });
      const [row] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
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
    } catch (error) { process.send!({ error: error instanceof Error ? error.message : "command error" }); }
  });
  process.send!(identity);
}
process.once("message", (url: string) => void start(url).catch(error => {
  process.send!({ error: error instanceof Error ? error.message : "startup error" });
}));
